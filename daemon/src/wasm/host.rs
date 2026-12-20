//! 宿主暴露给 Wasm 插件的函数（插件→宿主调用）。
//!
//! 安全定位：**只防插件缺陷，不防权限**。文件/网络/env 由 WASI 全授予（见 build_wasi_ctx）；
//! 本模块的 host_* 是 WASI 覆盖不到的能力：事件订阅、发消息、配置/KV、日志、跨插件 bus、
//! 进程(fork/exec/spawn/wait/kill，真 PID)、以及两个**危险**自替换函数。
//!
//! ⚠️ 危险函数（host_exec / host_plugin_exec）会替换正在运行的代码。README 必须明确警告：
//! 调用前请确保自己知道在干什么。这里仅在日志中打警告，不做拦截（权限全开策略）。

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};

use wasmtime::{Caller, Linker};

use super::abi::{self, MsgStoreRecord, OutMessage, SendRecord};

/// 待投给插件的事件（宿主→插件，插件 poll 拉取）。
/// 用 JSON 字符串承载事件信封（`{type,data}`），与 abi::PluginEvent 序列化一致。
pub type PendingEvent = String;

/// 待投给插件的 HTTP 请求（宿主命中路由后入队，插件 poll 取、处理后回写响应）。
#[derive(Debug, Clone)]
pub struct PendingHttpRequest {
    pub req_id: u64,
    pub method: String,
    pub path: String,
    /// 原始查询串（不含 ?）
    pub query: Option<String>,
    /// 请求头（名小写）
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// 插件对某个 HTTP 请求的响应（插件写、宿主读回）。
#[derive(Debug, Clone, Default)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub done: bool,
}

/// 插件实例与宿主之间共享的、可跨线程访问的邮箱。
/// Store 被移进插件线程后，宿主（server / 事件分发）无法拿到 &mut Store，
/// 因此统一走“队列 + poll”模型：宿主往队列塞，插件在 main 循环里 poll 取。
#[derive(Default, Clone)]
pub struct PluginMailbox {
    /// 返回值缓冲：host 函数把返回值写这里，插件用 ret_len/ret_read 取回。
    pub ret_buf: Arc<Mutex<Vec<u8>>>,
    /// 事件队列（message/command/log/bus）
    pub events: Arc<Mutex<VecDeque<PendingEvent>>>,
    /// HTTP 请求队列
    pub http_reqs: Arc<Mutex<VecDeque<PendingHttpRequest>>>,
    /// HTTP 响应表：req_id -> 响应（插件写、宿主轮询取）
    pub http_resps: Arc<Mutex<HashMap<u64, HttpResponse>>>,
    /// 下一个 HTTP 请求 id
    pub http_next_id: Arc<std::sync::atomic::AtomicU64>,
}

impl PluginMailbox {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn push_event(&self, ev: String) {
        self.events.lock().unwrap().push_back(ev);
    }
    pub fn pop_event(&self) -> Option<String> {
        self.events.lock().unwrap().pop_front()
    }
    pub fn push_http(&self, req: PendingHttpRequest) {
        self.http_reqs.lock().unwrap().push_back(req);
    }
    pub fn pop_http(&self) -> Option<PendingHttpRequest> {
        self.http_reqs.lock().unwrap().pop_front()
    }
    pub fn next_http_id(&self) -> u64 {
        self.http_next_id.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }
}

/// 每个插件实例的宿主可变状态（放进 Store<HostState>）。
pub struct HostState {
    pub plugin_name: String,
    pub wasi: wasmtime_wasi::WasiCtx,
    /// 本插件声明的订阅（register 后填充）
    pub decl: abi::RegisterDecl,
    /// 子进程表：插件 spawn 出的真 PID -> 句柄（宿主兜底回收）
    pub children: HashMap<u32, tokio::process::Child>,
    /// HTTP/WS 路由表（register 时写入；server 侧命中分发）
    pub router: Option<crate::wasm::Router>,
    /// UDS tunnel 表（wasi:sockets 无 UDS，宿主持有真连接）
    pub uds: Option<crate::wasm::UdsTunnels>,
    /// 指向运行器共享服务（配置/KV/bus/日志/消息历史/控制面）
    pub services: Arc<dyn HostServices>,
    /// 与插件线程外的宿主通信的邮箱（返回值/事件/HTTP）
    pub mailbox: PluginMailbox,
    /// 控制面接收端（stop/reload）；Clone 共享，ctl_poll 里 try_recv 取尽
    pub ctl_rx: Option<SharedCtlRx>,
    /// 本插件 i18n domain（线程启动前设置；无 domain 的 ${key} 按此解析）
    pub plugin_domain: String,
}

impl HostState {
    pub fn wasi_mut(&mut self) -> &mut wasmtime_wasi::WasiCtx {
        &mut self.wasi
    }
}

/// CtlRx 的共享包装：mpsc::Receiver 不 Clone，用 Mutex 包一层供 Caller 多次取用。
#[derive(Clone)]
pub struct SharedCtlRx(pub Arc<Mutex<std::sync::mpsc::Receiver<super::registry::CtlMsg>>>);

pub type SharedServices = Arc<dyn HostServices>;

impl HostState {
    #[allow(clippy::too_many_arguments)]
    pub fn with_services(
        name: &str,
        wasi: wasmtime_wasi::WasiCtx,
        services: Arc<dyn HostServices>,
        router: crate::wasm::Router,
        uds: crate::wasm::UdsTunnels,
        mailbox: PluginMailbox,
        ctl_rx: SharedCtlRx,
    ) -> Self {
        Self {
            plugin_name: name.to_string(),
            plugin_domain: name.to_string(),
            wasi,
            decl: Default::default(),
            children: HashMap::new(),
            router: Some(router),
            uds: Some(uds),
            services,
            mailbox,
            ctl_rx: Some(ctl_rx),
        }
    }
}

impl SharedCtlRx {
    pub fn try_recv(&self) -> Result<super::registry::CtlMsg, std::sync::mpsc::TryRecvError> {
        self.0.lock().unwrap().try_recv()
    }
}

/// 宿主服务 trait：把 daemon 的既有能力（配置、KV、存储、bus、控制面）抽象给 host_* 用。
/// 运行器不知晓具体实现，由 daemon 侧提供，解耦 wasm 与既有逻辑。
pub trait HostServices: Send + Sync {
    fn config_get(&self, scope: &str, key: &str) -> Option<String>;
    fn kv_get(&self, scope: &str, key: &str) -> Option<String>;
    fn kv_set(&self, scope: &str, key: &str, val: &str) -> anyhow::Result<()>;
    fn kv_del(&self, scope: &str, key: &str) -> anyhow::Result<()>;
    fn kv_list(&self, scope: &str, prefix: &str) -> Vec<String>;
    /// 发消息：UMO + 消息链(JSON)，返回 msg_id
    fn message_send(&self, msg: &OutMessage) -> anyhow::Result<String>;
    /// 记录一条 send 到 message 存储（信封）
    fn record_send(&self, rec: &MsgStoreRecord);
    /// 插件主动打日志
    fn log(&self, plugin: &str, level: &str, msg: &str);
    /// 插件主动打日志（带 vars 表，get_batch_text 同款 JSON）。
    /// 落盘存原始 ${var:xxx} + vars 字段；展示时才展开。默认退化为 log（忽略 vars）。
    fn log_ex(&self, plugin: &str, level: &str, msg: &str, _vars_json: &str) {
        self.log(plugin, level, msg);
    }
    /// 跨插件 bus：经宿主代理投递给目标插件
    fn bus_send(&self, from: &str, to_plugin: &str, table_json: &str) -> anyhow::Result<()>;
    /// register：声明订阅，返回冲突结果(JSON)
    fn register(&self, plugin: &str, decl: &abi::RegisterDecl) -> abi::RegResult;
    /// 控制面：启停别的插件
    fn ctrl_start(&self, name: &str, cmdline: &str) -> anyhow::Result<()>;
    fn ctrl_stop(&self, name: &str) -> anyhow::Result<()>;
    fn ctrl_reload(&self, name: &str) -> anyhow::Result<()>;
    fn ctrl_restart(&self, name: &str) -> anyhow::Result<()>;
    /// 查询 log / message（同款匹配条件），返回 JSON 数组字符串
    fn query_log(&self, cond: &abi::QueryCond) -> anyhow::Result<String>;
    fn query_message(&self, cond: &abi::QueryCond) -> anyhow::Result<String>;
    /// 列出插件 / 指令表 / 路由表
    fn list_plugins(&self) -> String;
    fn list_commands(&self) -> String;
    fn list_routes(&self) -> String;
    /// ⚠️ 危险：替换某个 Wasm 插件的代码为另一个 wasm（热替换该插件模块）
    fn plugin_exec(&self, target_plugin: &str, wasm_path: &str) -> anyhow::Result<()>;
    /// ⚠️⚠️ 极危险：替换 mlbot 框架自身二进制并重启（host_exec）
    fn exec_self(&self, path: &str, argv: &[String]) -> anyhow::Result<()>;
}

/// 构建 WASI 上下文：**全权限授予**（实验期跳过权限模型）。
/// 文件/网络/env/时钟/随机全部放行；TCP/UDP 原生可用（wasi:sockets）。
pub fn build_wasi_ctx(plugin_dir: &std::path::Path, name: &str) -> anyhow::Result<wasmtime_wasi::WasiCtx> {
    use wasmtime_wasi::{DirPerms, FilePerms, WasiCtxBuilder};
    let mut b = WasiCtxBuilder::new();
    b.inherit_stdio().inherit_env().inherit_args();
    // 插件目录可读写（其他路径由 wasi:sockets/filesystem 原生能力覆盖，全授予）
    b.preopened_dir(plugin_dir, "/plugin", DirPerms::all(), FilePerms::all());
    b.arg(name);
    Ok(b.build())
}

/// 把全部 host_* 注册到 linker（插件按名 import）。
pub fn register_host_functions(linker: &mut Linker<HostState>) -> anyhow::Result<()> {
    // ---- 订阅 ----
    linker.func_wrap("mlbot", "register", |mut c: Caller<'_, HostState>, decl_ptr: i64, decl_len: i32| -> i32 {
        let decl_json = read_str(&mut c, decl_ptr, decl_len);
        let decl: abi::RegisterDecl = serde_json::from_str(&decl_json.unwrap_or_default()).unwrap_or_default();
        let name = c.data().plugin_name.clone();
        let svc = c.data().services.clone();
        let mut res = svc.register(&name, &decl);
        // 路由声明：HTTP + WS，冲突语义 exact/prefix/root × normal/force
        if let Some(r) = c.data().router.clone() {
            let h = r.register(&name, &decl.http_routes, false);
            let w = r.register(&name, &decl.ws_routes, true);
            if h.iter().any(|x| !x.ok) || w.iter().any(|x| !x.ok) { res.ok = false; }
            let mut all: Vec<_> = h.into_iter().chain(w).filter(|x| x.conflict.is_some() || x.overridden).collect();
            if !all.is_empty() { res.conflict = Some(serde_json::to_string(&all).unwrap_or_default()); }
        }
        { let mut d = c.data_mut(); d.decl = decl; }
        write_return_str(&mut c, &serde_json::to_string(&res).unwrap_or_default());
        res.ok as i32
    })?;

    // ---- 发消息 ----
    linker.func_wrap("mlbot", "message_send", |mut c: Caller<'_, HostState>, ptr: i64, len: i32| -> i64 {
        let json = match read_str(&mut c, ptr, len) {
            Some(s) => s,
            None => return 0,
        };
        let msg: OutMessage = match serde_json::from_str(&json) {
            Ok(m) => m,
            Err(_) => return 0,
        };
        let svc = c.data().services.clone();
        match svc.message_send(&msg) {
            Ok(mid) => {
                // 记录 send 信封到存储
                let rec = MsgStoreRecord::Send(SendRecord {
                    umo: msg.umo.clone(),
                    message: msg.message.clone(),
                    message_id: Some(mid.clone()),
                    timestamp: Some(now_ts()),
                });
                svc.record_send(&rec);
                write_return_str(&mut c, &mid);
                1
            }
            Err(_) => 0,
        }
    })?;

    // ---- 配置 ----
    linker.func_wrap("mlbot", "config_get", |mut c: Caller<'_, HostState>, sp: i64, sl: i32, kp: i64, kl: i32| -> i64 {
        let scope = read_str(&mut c, sp, sl).unwrap_or_default();
        let key = read_str(&mut c, kp, kl).unwrap_or_default();
        let v = c.data().services.config_get(&scope, &key).unwrap_or_default();
        write_return_str(&mut c, &v);
        if v.is_empty() { 0 } else { 1 }
    })?;

    // ---- KV ----
    linker.func_wrap("mlbot", "kv_get", |mut c: Caller<'_, HostState>, sp: i64, sl: i32, kp: i64, kl: i32| -> i64 {
        let scope = read_str(&mut c, sp, sl).unwrap_or_default();
        let key = read_str(&mut c, kp, kl).unwrap_or_default();
        let v = c.data().services.kv_get(&scope, &key).unwrap_or_default();
        write_return_str(&mut c, &v);
        if v.is_empty() { 0 } else { 1 }
    })?;
    linker.func_wrap("mlbot", "kv_set", |mut c: Caller<'_, HostState>, sp: i64, sl: i32, kp: i64, kl: i32, vp: i64, vl: i32| -> i32 {
        let scope = read_str(&mut c, sp, sl).unwrap_or_default();
        let key = read_str(&mut c, kp, kl).unwrap_or_default();
        let val = read_str(&mut c, vp, vl).unwrap_or_default();
        match c.data().services.kv_set(&scope, &key, &val) { Ok(_) => 1, Err(_) => 0 }
    })?;
    linker.func_wrap("mlbot", "kv_del", |mut c: Caller<'_, HostState>, sp: i64, sl: i32, kp: i64, kl: i32| -> i32 {
        let scope = read_str(&mut c, sp, sl).unwrap_or_default();
        let key = read_str(&mut c, kp, kl).unwrap_or_default();
        match c.data().services.kv_del(&scope, &key) { Ok(_) => 1, Err(_) => 0 }
    })?;
    linker.func_wrap("mlbot", "kv_list", |mut c: Caller<'_, HostState>, sp: i64, sl: i32, pp: i64, pl: i32| -> i64 {
        let scope = read_str(&mut c, sp, sl).unwrap_or_default();
        let prefix = read_str(&mut c, pp, pl).unwrap_or_default();
        let arr = c.data().services.kv_list(&scope, &prefix).join("\n");
        write_return_str(&mut c, &arr);
        1
    })?;

    // ---- 日志 ----
    linker.func_wrap("mlbot", "log", |mut c: Caller<'_, HostState>, lp: i64, ll: i32, mp: i64, ml: i32| {
        let level = read_str(&mut c, lp, ll).unwrap_or_else(|| "INFO".into());
        let msg = read_str(&mut c, mp, ml).unwrap_or_default();
        let name = c.data().plugin_name.clone();
        c.data().services.log(&name, &level, &msg);
    })?;

    // 带 vars 的日志：落盘存原始 ${var:xxx} + vars 字段
    linker.func_wrap("mlbot", "log_ex", |mut c: Caller<'_, HostState>, lp: i64, ll: i32, mp: i64, ml: i32, vp: i64, vl: i32| {
        let level = read_str(&mut c, lp, ll).unwrap_or_else(|| "INFO".into());
        let msg = read_str(&mut c, mp, ml).unwrap_or_default();
        let vars = read_str(&mut c, vp, vl).unwrap_or_default();
        let name = c.data().plugin_name.clone();
        c.data().services.log_ex(&name, &level, &msg, &vars);
    })?;

    // ---- 跨插件 bus ----
    linker.func_wrap("mlbot", "bus_send", |mut c: Caller<'_, HostState>, tp: i64, tl: i32, jp: i64, jl: i32| -> i32 {
        let to = read_str(&mut c, tp, tl).unwrap_or_default();
        let tbl = read_str(&mut c, jp, jl).unwrap_or_default();
        let from = c.data().plugin_name.clone();
        let svc_ok = c.data().services.bus_send(&from, &to, &tbl).is_ok();
        super::registry::bus_deliver(&to, tbl);
        if svc_ok { 1 } else { 0 }
    })?;

    // ---- 控制面 ----
    linker.func_wrap("mlbot", "ctrl_start",   make_ctrl_fn(|s,n| s.ctrl_start(n, "")))?;
    linker.func_wrap("mlbot", "ctrl_stop",    make_ctrl_fn(|s,n| s.ctrl_stop(n)))?;
    linker.func_wrap("mlbot", "ctrl_reload",  make_ctrl_fn(|s,n| s.ctrl_reload(n)))?;
    linker.func_wrap("mlbot", "ctrl_restart", make_ctrl_fn(|s,n| s.ctrl_restart(n)))?;

    // ---- 查询 ----
    linker.func_wrap("mlbot", "query_log", |mut c: Caller<'_, HostState>, ptr: i64, len: i32| -> i64 {
        let cond = read_str(&mut c, ptr, len).and_then(|s| serde_json::from_str::<abi::QueryCond>(&s).ok()).unwrap_or_default();
        let r = c.data().services.query_log(&cond).unwrap_or_default();
        write_return_str(&mut c, &r);
        0i64
    })?;
    linker.func_wrap("mlbot", "query_message", |mut c: Caller<'_, HostState>, ptr: i64, len: i32| -> i64 {
        let cond = read_str(&mut c, ptr, len).and_then(|s| serde_json::from_str::<abi::QueryCond>(&s).ok()).unwrap_or_default();
        let r = c.data().services.query_message(&cond).unwrap_or_default();
        write_return_str(&mut c, &r);
        0i64
    })?;

    linker.func_wrap("mlbot", "list_plugins",  str0_fn(|s| s.list_plugins()))?;
    linker.func_wrap("mlbot", "list_commands", str0_fn(|s| s.list_commands()))?;
    linker.func_wrap("mlbot", "list_routes",   str0_fn(|s| s.list_routes()))?;

    // ---- UDS tunnel（wasi:sockets 不支持 sockaddr_un，宿主持真连接）----
    // 另：TCP/UDP 由 wasi:sockets 原生提供，插件直接用 std::net，无需 host_* 包装。
    register_uds_tunnel_fns(linker)?;

    // ---- 进程：真 PID（宿主自造，WASI 没有进程模型）----
    register_process_fns(linker)?;

    // ---- i18n 全套（全局影响主框架/其他插件；线程局部用 thread_*）----
    register_i18n_fns(linker)?;

    // ---- 返回值通道 + 事件/HTTP poll ----
    register_ret_and_poll_fns(linker)?;

    linker.func_wrap("mlbot", "poll_bus", |c: Caller<'_, HostState>| -> i64 {
        let name = c.data().plugin_name.clone();
        match super::registry::bus_poll(&name) {
            Some(s) => {
                let mb = &c.data().mailbox;
                let mut buf = mb.ret_buf.lock().unwrap();
                buf.clear();
                buf.extend_from_slice(s.as_bytes());
                buf.len() as i64
            }
            None => 0,
        }
    })?;
    // ---- 控制面：插件在 main 循环安全点 poll（stop/reload）----
    linker.func_wrap("mlbot", "ctl_poll", |c: Caller<'_, HostState>| -> i32 {
        let Some(rx) = c.data().ctl_rx.as_ref() else { return 0 };
        // 非阻塞取尽；返回位掩码：bit0=stop 请求, bit1=reload 请求
        let mut bits = 0i32;
        while let Ok(m) = rx.try_recv() {
            match m {
                super::registry::CtlMsg::Stop => bits |= 1,
                super::registry::CtlMsg::Reload => bits |= 2,
            }
        }
        bits
    })?;
    // 停止标志（epoch/信号之外的协作式标志；与 ctl_poll 的 stop 位同源）
    linker.func_wrap("mlbot", "stop_requested", |c: Caller<'_, HostState>| -> i32 {
        let Some(rx) = c.data().ctl_rx.as_ref() else { return 0 };
        let mut stop = false;
        while let Ok(m) = rx.try_recv() {
            if m == super::registry::CtlMsg::Stop { stop = true; }
        }
        if stop { 1 } else { 0 }
    })?;

    // ---- 两个危险自替换 ----
    linker.func_wrap("mlbot", "plugin_exec", |mut c: Caller<'_, HostState>, np: i64, nl: i32, wp: i64, wl: i32| -> i32 {
        let name = read_str(&mut c, np, nl).unwrap_or_default();
        let path = read_str(&mut c, wp, wl).unwrap_or_default();
        let who = c.data().plugin_name.clone();
        c.data().services.log(&who, "WARN", &format!("⚠️ plugin_exec 被调用：插件 {who} 请求把 {name} 的代码替换为 {path}"));
        match c.data().services.plugin_exec(&name, &path) { Ok(_) => 1, Err(_) => 0 }
    })?;
    linker.func_wrap("mlbot", "exec_self", |mut c: Caller<'_, HostState>, pp: i64, pl: i32, ap: i64, al: i32| -> i32 {
        let prog = read_str(&mut c, pp, pl).unwrap_or_default();
        let argv_json = read_str(&mut c, ap, al).unwrap_or_default();
        let argv: Vec<String> = serde_json::from_str(&argv_json).unwrap_or_default();
        let who = c.data().plugin_name.clone();
        c.data().services.log(&who, "WARN", &format!("⚠️⚠️ exec_self 被调用：插件 {who} 请求用 {prog} {argv:?} 替换 mlbot 框架自身"));
        match c.data().services.exec_self(&prog, &argv) { Ok(_) => 1, Err(_) => 0 }
    })?;

    Ok(())
}

/// UDS tunnel：插件拿 handle，宿主持有真 UDS 连接/监听。
/// 返回 handle；-1 表示失败（插件名/路径非法等）。
/// 从 wasm 线性内存读原始字节
fn read_bytes(caller: &mut Caller<'_, HostState>, p: i64, l: i32) -> Vec<u8> {
    let mem = match caller.get_export("memory").and_then(|m| m.into_memory()) { Some(m) => m, None => return vec![] };
    let (ptr, len) = (p as usize, l.max(0) as usize);
    let data = mem.data(&caller);
    if ptr.checked_add(len).map_or(true, |e| e > data.len()) { return vec![]; }
    data[ptr..ptr + len].to_vec()
}

/// 往 wasm 线性内存写原始字节（调用方保证 ptr+len 在插件分配的可写区内）
/// 往插件实例线性内存写字节，返回写入地址（宿主主动调 plugin_main 等用）。
pub fn write_bytes_to_store(
    store: &mut wasmtime::Store<HostState>,
    instance: &wasmtime::Instance,
    b: &[u8],
) -> anyhow::Result<usize> {
    let mem = instance
        .get_export(&mut *store, "memory")
        .and_then(|e| e.into_memory())
        .ok_or_else(|| anyhow::anyhow!("插件未导出 memory"))?;
    let base = mem.data(store).len();
    let needed = b.len().saturating_sub(0);
    // 增长一页以上空间，避免覆盖已有数据
    let pages = (needed + 0xffff) / 0x10000 + 1;
    let new = mem.grow(store, pages as u64).map_err(|e| anyhow::anyhow!("memory.grow 失败: {e}"))?;
    let at: usize = base.max((new as usize) * 0x10000);
    mem.write(store, at, b).map_err(|e| anyhow::anyhow!("写入插件内存失败: {e}"))?;
    Ok(at)
}

fn write_bytes(caller: &mut Caller<'_, HostState>, p: i64, b: &[u8]) -> i32 {
    let mem = match caller.get_export("memory").and_then(|m| m.into_memory()) { Some(m) => m, None => return -1 };
    let ptr = p as usize;
    let st = mem.data_mut(&mut *caller);
    if ptr.checked_add(b.len()).map_or(true, |e| e > st.len()) { return -1; }
    st[ptr..ptr + b.len()].copy_from_slice(b);
    b.len() as i32
}

/// UDS handle → 真 UnixStream（宿主持有；非阻塞）
pub(crate) fn last_error_msg() -> String { String::new() }

fn uds_streams() -> &'static Mutex<std::collections::BTreeMap<u64, Mutex<std::os::unix::net::UnixStream>>> {
    static S: std::sync::OnceLock<Mutex<std::collections::BTreeMap<u64, Mutex<std::os::unix::net::UnixStream>>>> = std::sync::OnceLock::new();
    S.get_or_init(|| Mutex::new(std::collections::BTreeMap::new()))
}

fn register_uds_tunnel_fns(linker: &mut Linker<HostState>) -> anyhow::Result<()> {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;
    // uds_open(path) -> handle（连接）
    linker.func_wrap("mlbot", "uds_open", |mut c: Caller<'_, HostState>, p: i64, l: i32| -> i64 {
        let path = match read_str(&mut c, p, l) { Some(s) => s, None => return -1 };
        let uds = match c.data().uds.clone() { Some(u) => u, None => return -1 };
        match UnixStream::connect(&path) {
            Ok(s) => { s.set_nonblocking(true).ok(); let h = { let mut uu = uds_streams().lock().unwrap(); uu.open(&path) }; uds_streams().lock().unwrap().insert(h, Mutex::new(s)); h as i64 }
            Err(_) => -1,
        }
    })?;
    // uds_send(handle, ptr, len) -> 写入字节数；-1 失败
    linker.func_wrap("mlbot", "uds_send", |mut c: Caller<'_, HostState>, h: i64, p: i64, l: i32| -> i32 {
        let b = read_bytes(&mut c, p, l);
        match uds_streams().lock().unwrap().get(&(h as u64)) { Some(m) => m.lock().unwrap().write_all(&b).map(|_| b.len() as i32).unwrap_or(-1), None => -1 }
    })?;
    // uds_recv(handle, buf_ptr, buf_len) -> 实际读取字节数；0 表示 EOF；-1 无数据/失败
    linker.func_wrap("mlbot", "uds_recv", |mut c: Caller<'_, HostState>, h: i64, p: i64, l: i32| -> i32 {
        let mut buf = vec![0u8; l.max(0) as usize];
        let n = match uds_streams().lock().unwrap().get(&(h as u64)) { Some(m) => m.lock().unwrap().read(&mut buf).unwrap_or(0), None => return -1 };
        if n == 0 { return 0; }
        write_bytes(&mut c, p, &buf[..n]); n as i32
    })?;
    linker.func_wrap("mlbot", "uds_close", |mut c: Caller<'_, HostState>, h: i64| -> i32 {
        uds_streams().lock().unwrap().remove(&(h as u64));
        if let Some(u) = c.data().uds.clone() { u.close(h as u64); } 0
    })?;
    Ok(())
}

/// 进程相关 host 函数：spawn/exec（真 PID）、wait、kill。裸 fork 在多线程宿主不安全，故意不暴露。
fn register_process_fns(linker: &mut Linker<HostState>) -> anyhow::Result<()> {
    // spawn(path, argv_json, env_json, cwd) -> pid(真) ; 失败 0
    linker.func_wrap("mlbot", "spawn",
        |mut c: Caller<'_, HostState>, pp: i64, pl: i32, ap: i64, al: i32, ep: i64, el: i32, cp: i64, cl: i32| -> i64 {
            let prog = match read_str(&mut c, pp, pl) { Some(s) => s, None => return 0 };
            let argv: Vec<String> = read_str(&mut c, ap, al).and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default();
            let env: HashMap<String,String> = read_str(&mut c, ep, el).and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default();
            let cwd = read_str(&mut c, cp, cl);
            let mut cmd = tokio::process::Command::new(&prog);
            cmd.args(&argv).envs(env).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
            if let Some(d) = cwd { cmd.current_dir(d); }
            match cmd.spawn() {
                Ok(child) => {
                    let pid = child.id().unwrap_or(0) as i64;
                    c.data().children.insert(pid as u32, child);
                    pid
                }
                Err(_) => 0,
            }
        })?;

    // wait(pid) -> exitcode ; -2 表示还在跑, -1 表示无此子进程（非阻塞 try_wait；
    // 需要阻塞等待请插件侧自行轮询。避免 async func_wrap 的复杂签名。）
    linker.func_wrap("mlbot", "wait", |mut c: Caller<'_, HostState>, pid: i64| -> i32 {
        let map = &mut c.data().children;
        let Some(child) = map.get_mut(&(pid as u32)) else { return -1; };
        match child.try_wait() {
            Ok(Some(st)) => { map.remove(&(pid as u32)); st.code().unwrap_or(-1) as i32 }
            Ok(None) => -2,               // 仍在运行
            Err(_) => -1,
        }
    })?;

    // kill(pid, sig) -> 0/1   （Unix 用 libc::kill；其他平台 best-effort）
    linker.func_wrap("mlbot", "kill", |mut c: Caller<'_, HostState>, pid: i64, sig: i32| -> i32 {
        let had = c.data().children.contains_key(&(pid as u32));
        #[cfg(unix)]
        { let r = unsafe { libc::kill(pid as i32, sig) }; if had && r == 0 { 1 } else { 0 } }
        #[cfg(not(unix))]
        { let _ = (pid, sig); if had { 1 } else { 0 } }
    })?;

    Ok(())
}

// ---------- 辅助 ----------

fn make_ctrl_fn<F>(f: F) -> impl Fn(Caller<'_, HostState>, i64, i32) -> i32
where F: Fn(&Arc<dyn HostServices>, &str) -> anyhow::Result<()> + Send + Sync + 'static {
    move |mut c: Caller<'_, HostState>, p: i64, l: i32| -> i32 {
        let name = read_str(&mut c, p, l).unwrap_or_default();
        match f(&c.data().services.clone(), &name) { Ok(_) => 1, Err(_) => 0 }
    }
}

fn str0_fn<F>(f: F) -> impl Fn(Caller<'_, HostState>) -> i64
where F: Fn(&Arc<dyn HostServices>) -> String + Send + Sync + 'static {
    move |mut c: Caller<'_, HostState>| -> i64 {
        let s = f(&c.data().services.clone());
        write_return_str(&mut c, &s);
        1
    }
}

/// 从 wasm 线性内存读 UTF-8 字符串（插件分配后传 ptr/len）。
fn read_str(caller: &mut Caller<'_, HostState>, ptr: i64, len: i32) -> Option<String> {
    let mem = caller.get_export("memory").and_then(|m| m.into_memory())?;
    let ptr = ptr as usize;
    let len = len as usize;
    let data = mem.data(&caller);
    if ptr.checked_add(len).map_or(true, |e| e > data.len()) { return None; }
    String::from_utf8(data[ptr..ptr + len].to_vec()).ok()
}

/// 写返回值字符串：写进 HostState.mailbox.ret_buf（宿主持有，跨调用存活）。
/// 插件读取流程：`ret_len()` 拿字节数 → 自己备好缓冲 → `ret_read(ptr, len)` 拷走 → UTF-8 解析。
/// 约定：所有返回串的 host_* 调用**先 ret_reset 再 write_return_str**（由 wr! 宏统一），
/// 因此每次调用后 ret_buf 里只有本次返回值，不会串到上一次。
fn write_return_str(caller: &mut Caller<'_, HostState>, s: &str) {
    let mb = &caller.data().mailbox;
    let mut buf = mb.ret_buf.lock().unwrap();
    buf.clear();
    buf.extend_from_slice(s.as_bytes());
}

/// 注册返回值通道 + 事件/HTTP poll 相关函数。由 register_host_functions 调用。
fn register_ret_and_poll_fns(linker: &mut Linker<HostState>) -> anyhow::Result<()> {
    // ---- 返回值通道 ----
    linker.func_wrap("mlbot", "ret_len", |c: Caller<'_, HostState>| -> i64 {
        c.data().mailbox.ret_buf.lock().unwrap().len() as i64
    })?;
    linker.func_wrap("mlbot", "ret_read", |mut c: Caller<'_, HostState>, p: i64, l: i32| -> i32 {
        let mem = match c.get_export("memory").and_then(|m| m.into_memory()) {
            Some(m) => m,
            None => return -1,
        };
        let rbuf = c.data().mailbox.ret_buf.clone(); let buf = rbuf.lock().unwrap();
        let n = (l as usize).min(buf.len());
        if n == 0 {
            return 0;
        }
        let ptr = p as usize;
        let data = mem.data(&c);
        if ptr.checked_add(n).map_or(true, |e| e > data.len()) {
            return -1;
        }
        // memory.data() 返回 &[u8]，需通过 mem.write 写入（wasmtime 安全 API）
        drop(data);
        if mem.write(&mut c, ptr, &buf[..n]).is_err() {
            return -1;
        }
        n as i32
    })?;

    // ---- 事件 poll（插件主循环拉取；Store 在插件线程内，宿主不能反调）----
    linker.func_wrap("mlbot", "poll_event", |c: Caller<'_, HostState>| -> i64 {
        match c.data().mailbox.pop_event() {
            Some(s) => {
                let mb = &c.data().mailbox;
                let mut buf = mb.ret_buf.lock().unwrap();
                buf.clear();
                buf.extend_from_slice(s.as_bytes());
                buf.len() as i64
            }
            None => 0,
        }
    })?;

    // ---- HTTP poll / respond ----
    linker.func_wrap("mlbot", "http_poll", |c: Caller<'_, HostState>| -> i64 {
        match c.data().mailbox.pop_http() {
            Some(req) => {
                let json = serde_json::json!({
                    "req_id": req.req_id,
                    "method": req.method,
                    "path": req.path,
                    "query": req.query,
                    "headers": req.headers,
                    "body_b64": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &req.body),
                });
                let s = json.to_string();
                let mb = &c.data().mailbox;
                let mut buf = mb.ret_buf.lock().unwrap();
                buf.clear();
                buf.extend_from_slice(s.as_bytes());
                buf.len() as i64
            }
            None => 0,
        }
    })?;
    linker.func_wrap(
        "mlbot",
        // 响应写入后通知 server 侧等待者（channel 由 http::set_wasm_notify 安装）
        "http_respond",
        |mut c: Caller<'_, HostState>,
         req_id: i64,
         status: i32,
         hp: i64,
         hl: i32,
         bp: i64,
         bl: i32|
         -> i32 {
            let headers = read_str(&mut c, hp, hl)
                .and_then(|s| serde_json::from_str::<Vec<(String, String)>>(s.as_str()).ok())
                .unwrap_or_default();
            let body = read_bytes(&mut c, bp, bl);
            let mut map = c.data().mailbox.http_resps.lock().unwrap();
            map.insert(
                req_id as u64,
                HttpResponse {
                    status: status as u16,
                    headers,
                    body,
                    done: true,
                },
            );
            drop(map);
            notify_http(&c.data().plugin_name, req_id as u64);
            0
        },
    )?;
    Ok(())
}

// 响应写入后通知 server 侧等待者（channel 由 http::install_http_notify 安装）
static HTTP_NOTIFY: std::sync::OnceLock<tokio::sync::mpsc::UnboundedSender<(String, u64)>> = std::sync::OnceLock::new();
pub fn install_http_notify(tx: tokio::sync::mpsc::UnboundedSender<(String, u64)>) { let _ = HTTP_NOTIFY.set(tx); }
fn notify_http(plugin: &str, id: u64) { if let Some(tx)=HTTP_NOTIFY.get() { let _=tx.send((plugin.to_string(),id)); } }

fn now_ts() -> i64 {
    chrono::Utc::now().timestamp()
}

// ==================== i18n host 函数（qx-locale 全套） ====================
// 全局函数（set_*/get_*）影响整个进程 = 主框架 + 其他插件的数据源；
// thread_* 系列是线程局部视图，各插件线程互不干扰。签名以 qx-locale 0.2.0-beta.1 为准，
// 若本地 cargo build 报签名不符，按 qx-locale 实际签名微调（已注明实验期）。

fn register_i18n_fns(linker: &mut Linker<HostState>) -> anyhow::Result<()> {
    use qx_locale as qx;
    use std::collections::HashMap;

    // 读一串
    macro_rules! rs { ($c:expr, $p:expr, $l:expr) => { read_str($c, $p, $l).unwrap_or_default() } }
    // 写返回值串（实验期 write_return_str 为 TODO 空壳，签名先到位）
    macro_rules! wr { ($c:expr, $s:expr) => { { write_return_str($c, &($s)); 1i64 } } }

    // ---- 版本/错误 ----
    linker.func_wrap("mlbot", "i18n_version", |mut c: Caller<'_, HostState>| -> i64 {
        wr!(&mut c, "0.2.0-beta.1")
    })?;
    linker.func_wrap("mlbot", "i18n_last_error", |mut c: Caller<'_, HostState>| -> i64 {
        wr!(&mut c, crate::wasm::host::last_error_msg())
    })?;

    // ---- 全局配置：1 串入 -> int ----
    macro_rules! i1s {
        ($nm:literal, $f:expr) => {
            linker.func_wrap("mlbot", $nm, |mut c: Caller<'_, HostState>, p: i64, l: i32| -> i32 {
                let s = rs!(&mut c, p, l);
                match $f(&s) { Ok(_) => 0, Err(_) => -1 }
            })?;
        };
    }
    i1s!("i18n_set_locale",  |s: &str| qx::set_locale(s));
    i1s!("i18n_set_domain",  |s: &str| qx::set_domain(s));
    // 目录/回退：JSON 数组串入
    i1s!("i18n_set_locale_dir", |s: &str| {
        let v: Vec<String> = serde_json::from_str(s).unwrap_or_default();
        qx::set_locale_dir(&v.iter().map(|s| s.clone()).collect::<Vec<_>>())
    });
    i1s!("i18n_set_fallback_order", |s: &str| {
        let v: Vec<String> = serde_json::from_str(s).unwrap_or_default();
        qx::set_fallback_order(&v.iter().map(|x| x.clone()).collect::<Vec<_>>())
    });

    // ---- 全局配置：0 入 -> 串 ----
    macro_rules! i0r {
        ($nm:literal, $f:expr) => {
            linker.func_wrap("mlbot", $nm, |mut c: Caller<'_, HostState>| -> i64 {
                let s = $f().unwrap_or_default(); wr!(&mut c, s)
            })?;
        };
    }
    i0r!("i18n_get_locale",          || qx::get_locale().map(|s| s));
    i0r!("i18n_get_system_locale",   || qx::get_system_locale().map(|s| s));
    i0r!("i18n_get_domain",          || qx::get_domain().map(|s| s));
    i0r!("i18n_get_locale_dir",      || qx::get_locale_dir().map(|v| serde_json::to_string(&v).unwrap_or_default()));
    i0r!("i18n_get_fallback_order",  || Ok::<String, anyhow::Error>(serde_json::to_string(&qx::get_fallback_order().unwrap_or_default()).unwrap_or_default()));

    // ---- 加载 ----
    linker.func_wrap("mlbot", "i18n_load_locale_file",
        |mut c: Caller<'_, HostState>, p:i64,pn:i32, l:i64,ln:i32, d:i64,dn:i32| -> i32 {
            let path = rs!(&mut c,p,pn); let loc = rs!(&mut c,l,ln); let dom = rs!(&mut c,d,dn);
            match qx::load_locale_file(&path, &loc, &dom) { Ok(_)=>0, Err(_)=>-1 }
        })?;
    linker.func_wrap("mlbot", "i18n_load_locale_bin",
        |mut c: Caller<'_, HostState>, b:i64,bn:i32, l:i64,ln:i32, d:i64,dn:i32| -> i32 {
            let bin = read_str(&mut c,b,bn).unwrap_or_default().into_bytes(); let loc = rs!(&mut c,l,ln); let dom = rs!(&mut c,d,dn);
            match qx::load_locale_bin(&bin, &loc, &dom) { Ok(_)=>0, Err(_)=>-1 }
        })?;

    // ---- 取文本 ----
    // get_text(key, domain?空=NULL, locale?空=NULL, vars_json?空=NULL)
    linker.func_wrap("mlbot", "i18n_get_text",
        |mut c: Caller<'_, HostState>, k:i64,kn:i32, d:i64,dn:i32, l:i64,ln:i32, v:i64,vn:i32| -> i64 {
            let key = rs!(&mut c,k,kn);
            let dom = read_str(&mut c,d,dn); let loc = read_str(&mut c,l,ln);
            let vars: HashMap<String,String> = read_str(&mut c,v,vn)
                .and_then(|s| serde_json::from_str::<HashMap<String,String>>(s.as_str()).ok())
                .unwrap_or_default();
            let dom = dom.filter(|s| !s.is_empty()); let loc = loc.filter(|s| !s.is_empty());
            let s = qx::get_text(&key, dom.as_deref(), loc.as_deref(), &vars).unwrap_or_default();
            wr!(&mut c, s)
        })?;
    linker.func_wrap("mlbot", "i18n_get_batch_text",
        |mut c: Caller<'_, HostState>, k:i64,kn:i32, d:i64,dn:i32, l:i64,ln:i32, v:i64,vn:i32| -> i64 {
            let keys: Vec<String> = read_str(&mut c,k,kn).and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default();
            let dom = read_str(&mut c,d,dn).filter(|s| !s.is_empty());
            let loc = read_str(&mut c,l,ln).filter(|s| !s.is_empty());
            let g: HashMap<String,String> = read_str(&mut c,v,vn)
                .and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default();
            let vars = qx::BatchVars::with_global(g);
            let ks: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
            match qx::get_batch_text(&ks, dom.as_deref(), loc.as_deref(), &vars) {
                Ok(res) => {
                    // 部分成功：成功 map + 失败 errors 都返回
                    let obj = serde_json::json!({
                        "map": res.iter_ordered().collect::<HashMap<_,_>>(),
                        "errors": res.iter_errors_ordered().collect::<Vec<_>>(),
                    });
                    wr!(&mut c, obj.to_string())
                }
                Err(_) => wr!(&mut c, "null"),
            }
        })?;

    // ---- 线程局部视图 ----
    linker.func_wrap("mlbot", "i18n_thread_enable",  |_c: Caller<'_, HostState>|->i32{ match qx::thread_locale_enable(){Ok(_)=>0,Err(_)=>-1} })?;
    linker.func_wrap("mlbot", "i18n_thread_disable", |_c: Caller<'_, HostState>|->i32{ {qx::thread_locale_disable();0} })?;
    macro_rules! ti1s {
        ($nm:literal, $f:expr) => {
            linker.func_wrap("mlbot", $nm, |mut c: Caller<'_, HostState>, p: i64, l: i32| -> i32 {
                let s = rs!(&mut c, p, l); match $f(&s) { Ok(_) => 0, Err(_) => -1 }
            })?;
        };
    }
    ti1s!("i18n_thread_set_locale", |s:&str| qx::thread_set_locale(s));
    ti1s!("i18n_thread_set_domain", |s:&str| qx::thread_set_domain(s));
    ti1s!("i18n_thread_set_locale_dir", |s:&str| {
        let v:Vec<String>=serde_json::from_str(s).unwrap_or_default();
        qx::thread_set_locale_dir(&v.iter().map(|s| s.clone()).collect::<Vec<_>>())
    });
    ti1s!("i18n_thread_set_fallback_order", |s:&str| {
        let v:Vec<String>=serde_json::from_str(s).unwrap_or_default();
        qx::thread_set_fallback_order(&v.iter().map(|x|x.as_str()).collect::<Vec<_>>())
    });
    macro_rules! ti0r {
        ($nm:literal, $f:expr) => {
            linker.func_wrap("mlbot", $nm, |mut c: Caller<'_, HostState>| -> i64 {
                let s = $f().unwrap_or_default(); wr!(&mut c, s)
            })?;
        };
    }
    ti0r!("i18n_thread_get_locale",         || qx::thread_get_locale().map(|s|s));
    ti0r!("i18n_thread_get_system_locale",  || qx::thread_get_system_locale().map(|s|s));
    ti0r!("i18n_thread_get_domain",         || qx::thread_get_domain().map(|s|s));
    ti0r!("i18n_thread_get_locale_dir",     || qx::thread_get_locale_dir().map(|v| serde_json::to_string(&v).unwrap_or_default()));
    ti0r!("i18n_thread_get_fallback_order", || Ok::<String,anyhow::Error>(serde_json::to_string(&qx::thread_get_fallback_order().unwrap_or_default()).unwrap_or_default()));
    linker.func_wrap("mlbot", "i18n_thread_load_locale_file",
        |mut c: Caller<'_, HostState>, p:i64,pn:i32, l:i64,ln:i32, d:i64,dn:i32| -> i32 {
            let path=rs!(&mut c,p,pn); let loc=rs!(&mut c,l,ln); let dom=rs!(&mut c,d,dn);
            match qx::thread_load_locale_file(&path, &loc, &dom){Ok(_)=>0,Err(_)=>-1}
        })?;
    linker.func_wrap("mlbot", "i18n_thread_load_locale_bin",
        |mut c: Caller<'_, HostState>, b:i64,bn:i32, l:i64,ln:i32, d:i64,dn:i32| -> i32 {
            let bin=read_str(&mut c,b,bn).unwrap_or_default().into_bytes(); let loc=rs!(&mut c,l,ln); let dom=rs!(&mut c,d,dn);
            match qx::thread_load_locale_bin(&bin, &loc, &dom){Ok(_)=>0,Err(_)=>-1}
        })?;
    linker.func_wrap("mlbot", "i18n_thread_get_text",
        |mut c: Caller<'_, HostState>, k:i64,kn:i32, d:i64,dn:i32, l:i64,ln:i32, v:i64,vn:i32| -> i64 {
            let key=rs!(&mut c,k,kn);
            let dom=read_str(&mut c,d,dn).filter(|s|!s.is_empty()); let loc=read_str(&mut c,l,ln).filter(|s|!s.is_empty());
            let vars:HashMap<String,String>=read_str(&mut c,v,vn).and_then(|s|serde_json::from_str(&s).ok()).unwrap_or_default();
            let s=qx::thread_get_text(&key, dom.as_deref(), loc.as_deref(), &vars).unwrap_or_default();
            wr!(&mut c, s)
        })?;
    linker.func_wrap("mlbot", "i18n_thread_get_batch_text",
        |mut c: Caller<'_, HostState>, k:i64,kn:i32, d:i64,dn:i32, l:i64,ln:i32, v:i64,vn:i32| -> i64 {
            let keys:Vec<String>=read_str(&mut c,k,kn).and_then(|s|serde_json::from_str(&s).ok()).unwrap_or_default();
            let dom=read_str(&mut c,d,dn).filter(|s|!s.is_empty()); let loc=read_str(&mut c,l,ln).filter(|s|!s.is_empty());
            let g:HashMap<String,String>=read_str(&mut c,v,vn).and_then(|s|serde_json::from_str(&s).ok()).unwrap_or_default();
            let vars=qx::BatchVars::with_global(g);
            let ks:Vec<&str>=keys.iter().map(|s|s.as_str()).collect();
            match qx::thread_get_batch_text(&ks, dom.as_deref(), loc.as_deref(), &vars) {
                Ok(res)=>{ let obj=serde_json::json!({"map":res.iter_ordered().collect::<HashMap<_,_>>(),"errors":res.iter_errors_ordered().collect::<Vec<_>>()}); wr!(&mut c,obj.to_string()) }
                Err(_)=>wr!(&mut c,"null"),
            }
        })?;

    // ---- 规范化工具 ----
    linker.func_wrap("mlbot", "i18n_canonical_locale", |mut c: Caller<'_, HostState>, p:i64,l:i32|->i64{
        let s=rs!(&mut c,p,l); let r=qx::canonical_locale(&s).unwrap_or_default(); wr!(&mut c,r)
    })?;
    linker.func_wrap("mlbot", "i18n_locale_match_key", |mut c: Caller<'_, HostState>, p:i64,l:i32|->i64{
        let s=rs!(&mut c,p,l); let r=qx::locale_match_key(&s).unwrap_or_default(); wr!(&mut c,r)
    })?;

    Ok(())
}

// ==================== Stub 服务 ====================
// 默认空实现：让 PluginManager 在无真实宿主服务时也能编译/运行（实验期骨架）。
// daemon 启动时应以真实实现覆盖（PluginManager::with_services）。

#[derive(Default)]
pub struct StubServices;

impl HostServices for StubServices {
    fn config_get(&self, _s: &str, _k: &str) -> Option<String> { None }
    fn kv_get(&self, _s: &str, _k: &str) -> Option<String> { None }
    fn kv_set(&self, _s: &str, _k: &str, _v: &str) -> anyhow::Result<()> { Ok(()) }
    fn kv_del(&self, _s: &str, _k: &str) -> anyhow::Result<()> { Ok(()) }
    fn kv_list(&self, _s: &str, _p: &str) -> Vec<String> { vec![] }
    fn message_send(&self, _m: &OutMessage) -> anyhow::Result<String> { Ok(String::new()) }
    fn record_send(&self, _r: &MsgStoreRecord) {}
    fn log(&self, p: &str, l: &str, m: &str) { println!("[{l}] {p}: {m}"); }
    fn bus_send(&self, _f: &str, _t: &str, _j: &str) -> anyhow::Result<()> { Ok(()) }
    fn register(&self, _p: &str, d: &abi::RegisterDecl) -> abi::RegResult {
        abi::RegResult { ok: true, conflict: None, overridden: false, by: None }
    }
    fn ctrl_start(&self, _n: &str, _c: &str) -> anyhow::Result<()> { Ok(()) }
    fn ctrl_stop(&self, _n: &str) -> anyhow::Result<()> { Ok(()) }
    fn ctrl_reload(&self, _n: &str) -> anyhow::Result<()> { Ok(()) }
    fn ctrl_restart(&self, _n: &str) -> anyhow::Result<()> { Ok(()) }
    fn query_log(&self, _c: &abi::QueryCond) -> anyhow::Result<String> { Ok("[]".into()) }
    fn query_message(&self, _c: &abi::QueryCond) -> anyhow::Result<String> { Ok("[]".into()) }
    fn list_plugins(&self) -> String { "[]".into() }
    fn list_commands(&self) -> String { "[]".into() }
    fn list_routes(&self) -> String { "[]".into() }
    fn plugin_exec(&self, _n: &str, _p: &str) -> anyhow::Result<()> { Ok(()) }
    fn exec_self(&self, _p: &str, _a: &[String]) -> anyhow::Result<()> { Ok(()) }
}

pub fn install_http_notify(tx: tokio::sync::mpsc::UnboundedSender<(String,u64)>) { let _=HTTP_NOTIFY.set(tx); }
pub fn take_http_resp(owner: &str, id: u64) -> Option<HttpResponse> { http_resp_map().lock().unwrap().remove(&(owner.to_string(), id)) }
pub(crate) fn store_http_resp(owner:&str,id:u64,r:HttpResponse){ http_resp_map().lock().unwrap().insert((owner.to_string(),id),r); let _=(owner,id); }
