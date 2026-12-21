//! mlbot Wasm 插件 SDK（Rust）。
//!
//! 插件只需：
//! ```ignore
//! use mlbot_plugin_sdk as sdk;
//!
//! sdk::plugin_main!(my_main);   // 主逻辑入口（返回值 i32）
//! fn my_main(cmdline: String) -> i32 {
//!     sdk::register(r#"{"commands":["hello"],"listen_message":true}"#);
//!     0
//! }
//! ```
//! 宿主会在收到消息/指令时调用插件导出的 `plugin_event_message` / `plugin_event_command` /
//! `plugin_event_log` / `plugin_bus`，插件可用 `sdk::message_send(...)` 回消息。
//!
//! ABI 约定（与 daemon/src/wasm/abi.rs 对齐）：
//! - 字符串跨边界统一 **ptr(i64) + len(i32)**，UTF-8。
//! - 宿主返回的字符串是 JSON（或空串），插件自行 serde 解析。
//! - 接收事件组件 **大写**（Plain/At/Image...），发送组件 **小写**（plain/at/image...）。

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

// ==================== 宿主导入（插件 → 宿主） ====================
//
// 注意：extern 声明放在私有 `raw` 模块里，避免与下面的高层封装同名
// （register / message_send / kv_get ...）造成 E0428 重复定义冲突。

mod raw {
    #[link(wasm_import_module = "mlbot")]
    unsafe extern "C" {
        pub(super) fn register(decl_ptr: i64, decl_len: i32) -> i32;
        pub(super) fn message_send(ptr: i64, len: i32) -> i64;
        pub(super) fn config_get(sp: i64, sl: i32, kp: i64, kl: i32) -> i64;
        pub(super) fn kv_get(sp: i64, sl: i32, kp: i64, kl: i32) -> i64;
        pub(super) fn kv_set(sp: i64, sl: i32, kp: i64, kl: i32, vp: i64, vl: i32) -> i32;
        pub(super) fn kv_del(sp: i64, sl: i32, kp: i64, kl: i32) -> i32;
        pub(super) fn kv_list(sp: i64, sl: i32, pp: i64, pl: i32) -> i64;
        pub(super) fn log(lp: i64, ll: i32, mp: i64, ml: i32);
        pub(super) fn bus_send(tp: i64, tl: i32, jp: i64, jl: i32) -> i32;
        pub(super) fn query_log(ptr: i64, len: i32) -> i64;
        pub(super) fn query_message(ptr: i64, len: i32) -> i64;
        pub(super) fn plugin_exec(np: i64, nl: i32, wp: i64, wl: i32) -> i32;
        pub(super) fn exec_self(pp: i64, pl: i32, ap: i64, al: i32) -> i32;
        pub(super) fn spawn(
            pp: i64, pl: i32, ap: i64, al: i32, ep: i64, el: i32, cp: i64, cl: i32,
        ) -> i64;
        pub(super) fn wait(pid: i64) -> i32;
        pub(super) fn kill(pid: i64, sig: i32) -> i32;
        pub(super) fn ctrl_start(np: i64, nl: i32) -> i32;
        pub(super) fn ctrl_stop(np: i64, nl: i32) -> i32;
        pub(super) fn ctrl_reload(np: i64, nl: i32) -> i32;
        pub(super) fn ctrl_restart(np: i64, nl: i32) -> i32;
        // UDS 隧道
        pub(super) fn uds_open(p: i64, l: i32) -> i64;
        pub(super) fn uds_send(h: i64, p: i64, l: i32) -> i32;
        pub(super) fn uds_recv(h: i64, p: i64, l: i32) -> i32;
        pub(super) fn uds_close(h: i64) -> i32;
        // 返回值 / 事件轮询 / 控制面
        pub(super) fn ret_len() -> i32;
        pub(super) fn ret_read(ptr: i64, len: i32) -> i32;
        pub(super) fn poll_event() -> i32;
        pub(super) fn poll_bus() -> i32;
        pub(super) fn ctl_poll() -> i32;
        pub(super) fn stop_requested() -> i32;
    }
}

// ==================== 字符串跨边界辅助 ====================

unsafe fn read_ret(ptr_len: i64) -> String {
    // 宿主返回：高 32 位 = len，低 32 位 = ptr（与 daemon host.rs write_return_str 约定一致）
    let len = (ptr_len >> 32) as i32;
    let ptr = (ptr_len & 0xffff_ffff) as i64;
    if ptr == 0 || len <= 0 {
        return String::new();
    }
    let slice = std::slice::from_raw_parts(ptr as *const u8, len as usize);
    String::from_utf8_lossy(slice).into_owned()
}

fn with_str<T>(s: &str, f: impl FnOnce(i64, i32) -> T) -> T {
    f(s.as_ptr() as i64, s.len() as i32)
}

// ==================== 高层封装 ====================

/// 声明式订阅（指令 / 消息 / 日志 / 路由）。传 JSON 字符串或 RegisterDecl。
pub fn register_json(decl_json: &str) -> i32 {
    unsafe { with_str(decl_json, |p, l| raw::register(p, l)) }
}

pub fn register(decl: &RegisterDecl) -> i32 {
    let s = serde_json::to_string(decl).unwrap_or_default();
    register_json(&s)
}

/// 发送消息。message 为**小写组件**的 JSON 数组，umo 为目标会话。返回 msg_id（宿主支持时）。
pub fn message_send(umo: &str, message_json: &str) -> Option<String> {
    let req = format!(r#"{{"umo":{},"message":{}}}"#, json_str(umo), message_json);
    let r = unsafe { with_str(&req, |p, l| raw::message_send(p, l)) };
    let s = unsafe { read_ret(r) };
    if s.is_empty() { None } else { Some(s) }
}

/// 快捷：发纯文本。
pub fn send_text(umo: &str, text: &str) {
    let t = serde_json::to_string(text).unwrap_or_default();
    let _ = message_send(umo, &format!(r#"[{{"type":"plain","text":{t}}}]"#));
}

pub fn config_get(scope: &str, key: &str) -> String {
    unsafe {
        let r = with_str(scope, |sp, sl| with_str(key, |kp, kl| raw::config_get(sp, sl, kp, kl)));
        read_ret(r)
    }
}

pub fn kv_get(scope: &str, key: &str) -> String {
    unsafe {
        let r = with_str(scope, |sp, sl| with_str(key, |kp, kl| raw::kv_get(sp, sl, kp, kl)));
        read_ret(r)
    }
}

pub fn kv_set(scope: &str, key: &str, val: &str) -> i32 {
    unsafe { with_str(scope, |sp, sl| with_str(key, |kp, kl| with_str(val, |vp, vl| raw::kv_set(sp, sl, kp, kl, vp, vl))) )}
}

pub fn kv_del(scope: &str, key: &str) -> i32 {
    unsafe { with_str(scope, |sp, sl| with_str(key, |kp, kl| raw::kv_del(sp, sl, kp, kl))) }
}

pub fn kv_list(scope: &str, prefix: &str) -> String {
    unsafe {
        let r = with_str(scope, |sp, sl| with_str(prefix, |pp, pl| raw::kv_list(sp, sl, pp, pl)));
        read_ret(r)
    }
}

pub fn log(level: &str, msg: &str) {
    unsafe { with_str(level, |lp, ll| with_str(msg, |mp, ml| raw::log(lp, ll, mp, ml))) }
}

pub fn bus_send(target: &str, json: &str) -> i32 {
    unsafe { with_str(target, |tp, tl| with_str(json, |jp, jl| raw::bus_send(tp, tl, jp, jl))) }
}

pub fn query_log(cond_json: &str) -> String {
    unsafe { let r = with_str(cond_json, |p, l| raw::query_log(p, l)); read_ret(r) }
}

pub fn query_message(cond_json: &str) -> String {
    unsafe { let r = with_str(cond_json, |p, l| raw::query_message(p, l)); read_ret(r) }
}

/// ⚠️ 危险：替换 mlbot 自身代码（宿主 exec）。仅在明确知道后果时调用。
pub fn exec_self(path: &str, args_json: &str) -> i32 {
    unsafe { with_str(path, |pp, pl| with_str(args_json, |ap, al| raw::exec_self(pp, pl, ap, al))) }
}

/// ⚠️ 危险：替换本插件代码为另一个 wasm（宿主语义）。
pub fn plugin_exec(name: &str, wasm_path: &str) -> i32 {
    unsafe { with_str(name, |np, nl| with_str(wasm_path, |wp, wl| raw::plugin_exec(np, nl, wp, wl))) }
}

/// 生成子进程（真 PID）。env/cwd 传 JSON（{} / "" 表示不设）。返回 pid，<0 为失败。
pub fn spawn(prog: &str, args_json: &str, env_json: &str, cwd: &str) -> i64 {
    unsafe {
        with_str(prog, |pp, pl| with_str(args_json, |ap, al| with_str(env_json, |ep, el| with_str(cwd, |cp, cl|
            raw::spawn(pp, pl, ap, al, ep, el, cp, cl)))))
    }
}

pub fn wait(pid: i64) -> i32 { unsafe { raw::wait(pid) } }
pub fn kill(pid: i64, sig: i32) -> i32 { unsafe { raw::kill(pid, sig) } }

pub fn ctrl_start(name: &str) -> i32 { unsafe { with_str(name, |p, l| raw::ctrl_start(p, l)) } }
pub fn ctrl_stop(name: &str) -> i32 { unsafe { with_str(name, |p, l| raw::ctrl_stop(p, l)) } }
pub fn ctrl_reload(name: &str) -> i32 { unsafe { with_str(name, |p, l| raw::ctrl_reload(p, l)) } }
pub fn ctrl_restart(name: &str) -> i32 { unsafe { with_str(name, |p, l| raw::ctrl_restart(p, l)) } }

fn json_str(s: &str) -> String { serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into()) }

pub fn parse<T: DeserializeOwned>(s: &str) -> Option<T> { serde_json::from_str(s).ok() }

// ==================== 常用类型（接收：大写） ====================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub umo: String,
    #[serde(default)] pub message_str: Option<String>,
    #[serde(default)] pub message_id: Option<String>,
    #[serde(default)] pub timestamp: Option<i64>,
    pub sender: Sender,
    #[serde(default)] pub group: Option<GroupInfo>,
    pub message: Vec<InComponent>,
    #[serde(default)] pub raw_message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InCommand {
    #[serde(rename = "type")] pub msg_type: String,
    pub umo: String,
    #[serde(default)] pub message_str: Option<String>,
    #[serde(default)] pub message_id: Option<String>,
    #[serde(default)] pub timestamp: Option<i64>,
    pub sender: Sender,
    #[serde(default)] pub group: Option<GroupInfo>,
    pub command: Vec<Vec<InComponent>>,
    #[serde(default)] pub raw_message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sender { pub user_id: String, #[serde(default)] pub nickname: Option<String> }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupInfo { pub group_id: String, #[serde(default)] pub group_name: Option<String> }

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum InComponent {
    Plain { text: String },
    At { qq: String, #[serde(default)] name: Option<String> },
    AtAll,
    Image { #[serde(default)] file: Option<String>, #[serde(default)] url: Option<String> },
    Reply { id: String },
    Face { id: String },
    #[serde(other)] Unknown,
}

impl InCommand {
    /// argv0 文本（指令名，不含 prefix）；argv[i] 拼纯文本。
    pub fn arg_text(&self, idx: usize) -> String {
        self.command.get(idx).map(|seg| seg.iter().filter_map(|c| match c {
            InComponent::Plain { text } => Some(text.as_str()), _ => None,
        }).collect::<Vec<_>>().concat()).unwrap_or_default()
    }
    pub fn argc(&self) -> usize { self.command.len() }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RegisterDecl {
    #[serde(default)] pub commands: Vec<String>,
    #[serde(default)] pub listen_message: bool,
    #[serde(default)] pub listen_log: Option<LogListen>,
    #[serde(default)] pub http_routes: Vec<RouteDecl>,
    #[serde(default)] pub ws_routes: Vec<RouteDecl>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogListen { pub scope: String, #[serde(default)] pub plugin_id: Option<String> }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteDecl { pub path: String, pub kind: String, #[serde(default)] pub mode: String }

// ==================== 导出宏 ====================

/// 生成 plugin_main / plugin_stop / plugin_reload 导出。
/// 用法：`plugin_main!(my_fn);` 其中 `fn my_fn(cmdline: String) -> i32`
#[macro_export]
macro_rules! plugin_main {
    ($main:ident) => {
        #[no_mangle]
        pub extern "C" fn plugin_main(cmdline_ptr: i64, cmdline_len: i32) -> i32 {
            let cmdline = unsafe {
                let s = std::slice::from_raw_parts(cmdline_ptr as *const u8, cmdline_len as usize);
                String::from_utf8_lossy(s).into_owned()
            };
            $main(cmdline)
        }

        #[no_mangle]
        pub extern "C" fn plugin_stop() {}

        #[no_mangle]
        pub extern "C" fn plugin_reload() -> i32 { 0 }
    };
    // 注：plugin_bus 不再在此生成，改由 plugin_bus_handler! 提供，
    // 避免与 plugin_bus_handler! 重复定义（E0428）。未用 bus 的插件
    // 不导出 plugin_bus，宿主 get_typed_func 取不到会安全跳过。
}

/// 生成事件接收导出。
/// ```
/// plugin_events! {
///     message |m: InMessage| { /* ... */ },
///     command |c: InCommand| { /* ... */ },
/// }
/// ```
#[macro_export]
macro_rules! plugin_events {
    // TT-muncher：逐条消费 arm，支持 message/command/log 任意顺序、类型注解可选。
    () => {};
    ( message |$m:ident $(: $_mt:ty)?| $mb:block $($rest:tt)* ) => {
        #[no_mangle] pub extern "C" fn plugin_event_message(p: i64, l: i32) {
            let raw = unsafe { std::slice::from_raw_parts(p as *const u8, l as usize) };
            if let Ok($m) = serde_json::from_slice::<$crate::InMessage>(raw) { $mb }
        }
        $crate::plugin_events! { $($rest)* }
    };
    ( command |$c:ident $(: $_ct:ty)?| $cb:block $($rest:tt)* ) => {
        #[no_mangle] pub extern "C" fn plugin_event_command(p: i64, l: i32) {
            let raw = unsafe { std::slice::from_raw_parts(p as *const u8, l as usize) };
            if let Ok($c) = serde_json::from_slice::<$crate::InCommand>(raw) { $cb }
        }
        $crate::plugin_events! { $($rest)* }
    };
    ( log |$l:ident $(: $_lt:ty)?| $lb:block $($rest:tt)* ) => {
        #[no_mangle] pub extern "C" fn plugin_event_log(p: i64, l: i32) {
            let raw = unsafe { std::slice::from_raw_parts(p as *const u8, l as usize) };
            if let Ok($l) = serde_json::from_slice::<serde_json::Value>(raw) { $lb }
        }
        $crate::plugin_events! { $($rest)* }
    };
}

/// 覆盖 plugin_bus 接收（默认宏里是空的）。
#[macro_export]
macro_rules! plugin_bus_handler {
    ($h:ident) => {
        #[no_mangle]
        pub extern "C" fn plugin_bus(p: i64, l: i32) {
            let raw = unsafe { std::slice::from_raw_parts(p as *const u8, l as usize) };
            let v = serde_json::from_slice::<serde_json::Value>(raw).unwrap_or_default();
            $h(v);
        }
    };
}

// ==================== UDS 隧道（宿主持真连接，Wasm 侧拿 handle） ====================
// extern 声明已并入上方 `mod raw`。

fn str_ptr(s: &str) -> i64 { s.as_ptr() as i64 }

pub fn uds_open(path: &str) -> i64 { unsafe { raw::uds_open(str_ptr(path), path.len() as i32) } }
pub fn uds_send(h: i64, b: &[u8]) -> i32 { unsafe { raw::uds_send(h, b.as_ptr() as i64, b.len() as i32) } }
pub fn uds_recv(h: i64, buf: &mut [u8]) -> i32 { unsafe { raw::uds_recv(h, buf.as_mut_ptr() as i64, buf.len() as i32) } }
pub fn uds_close(h: i64) -> i32 { unsafe { raw::uds_close(h) } }


// ==================== 返回值 / 事件轮询 / 控制面 ====================

/// 取上一次宿主调用写入的返回串配置（config_get/kv_get/query_* 等）。
pub fn take_ret_string() -> Option<String> {
    unsafe {
        let n = raw::ret_len();
        if n <= 0 { return None; }
        let mut v = vec![0u8; n as usize];
        let r = raw::ret_read(v.as_mut_ptr() as i64, n as i32);
        if r < 0 { return None; }
        String::from_utf8(v).ok()
    }
}

pub fn poll_event_json() -> Option<String> {
    unsafe { let n = raw::poll_event(); if n <= 0 { None } else { take_ret_string() } }
}

pub fn ctl_flags() -> i32 { unsafe { raw::ctl_poll() } }
pub fn stopping() -> bool { unsafe { raw::stop_requested() != 0 } }
pub fn poll_bus_json() -> Option<String> {
    unsafe { let n = raw::poll_bus(); if n <= 0 { None } else { take_ret_string() } }
}
