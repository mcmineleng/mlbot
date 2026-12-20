//! 总线：维护已注册插件客户端、路由表与请求关联（按 id 回包）。
//! 父为服务端、子为客户端，故用 pending map 以 uuid 关联请求/响应。

use crate::log;
use std::collections::HashMap;
use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::{mpsc, oneshot};

use crate::proto::{
    CommandList, CommandListResp, CommandRegResult, CommandRegister, CommandRegisterResp, Envelope,
    Register, Routes,
};

/// 一个已注册的插件客户端。out 为该连接写端的发送句柄。
#[derive(Debug)]
#[allow(dead_code)] // id/platform 为按平台路由预留
pub struct Client {
    pub id: String,
    pub caps: Vec<String>,
    pub routes: Routes,
    pub platform: Option<String>,
    pub out: mpsc::Sender<Envelope>,
}

#[derive(Clone)]
pub struct Bus {
    inner: Arc<Inner>,
}

/// 一条 /onebot/v11 正向 WS 订阅：插件 id（握手 ?id= 声明）+ 原始 OB11 帧回写通道。
struct Ob11Sub {
    plugin_id: String,
    tx: mpsc::Sender<serde_json::Value>,
}

struct Inner {
    clients: DashMap<String, Client>,
    /// 路由归属：path -> plugin id（后注册覆盖先注册）
    http_routes: DashMap<String, String>,
    /// 后缀模式前缀路由归属：prefix -> plugin id（贪婪，注册即覆盖子树；多前缀命中取最长）
    http_prefix_routes: DashMap<String, String>,
    /// 根路由模式前缀路由归属：prefix -> plugin id（兜底，不覆盖已有；多前缀命中取最长）
    http_root_routes: DashMap<String, String>,
    ws_routes: DashMap<String, String>,
    /// 指令名（不含前缀）-> plugin id
    commands: DashMap<String, String>,
    /// 指令注册模式（不含前缀）-> true=force 强制覆盖。仅记录最近一次成功注册的模式。
    command_modes: DashMap<String, bool>,
    /// 平台 -> adapter 插件 id
    adapters: DashMap<String, String>,
    /// 请求关联
    pending: DashMap<String, oneshot::Sender<Envelope>>,
    /// WS 连接：conn id -> 该连接的回复通道（插件 -> 客户端）
    ws_conns: DashMap<String, mpsc::Sender<Envelope>>,
    /// 适配器（OB11）action 发送端：echo, action 帧
    action_tx: tokio::sync::Mutex<Option<mpsc::Sender<(String, serde_json::Value)>>>,
    /// 根端点正向 WS 订阅者（插件端）：conn owner -> (插件 id, 原始 OB11 帧回写通道)。
    /// 适配器来的 OB11 事件经此聚合广播给全部订阅插件，并按注册指令差异化附加 command。
    ob11_subs: DashMap<u64, Ob11Sub>,
    /// 指令前缀（如 "/"），由配置注入，dispatch 命中内置指令时使用
    command_prefix: std::sync::RwLock<String>,
    /// 配置目录与插件目录：供内置 /help <插件id> 读取 manifest。
    /// (base_dir, plugins_dir)
    paths: std::sync::RwLock<Option<(std::path::PathBuf, std::path::PathBuf)>>,
}

/// register 结果中需要回给插件的指令注册细项。
pub struct RegisterReport {
    pub command_results: Vec<CommandRegResult>,
    pub warn: Option<String>,
}

impl Bus {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                clients: DashMap::new(),
                http_routes: DashMap::new(),
                http_prefix_routes: DashMap::new(),
                http_root_routes: DashMap::new(),
                ws_routes: DashMap::new(),
                commands: DashMap::new(),
                command_modes: DashMap::new(),
                adapters: DashMap::new(),
                pending: DashMap::new(),
                ws_conns: DashMap::new(),
                action_tx: tokio::sync::Mutex::new(None),
                ob11_subs: DashMap::new(),
                command_prefix: std::sync::RwLock::new("/".into()),
                paths: std::sync::RwLock::new(None),
            }),
        }
    }

    pub fn set_paths(&self, base_dir: std::path::PathBuf, plugins_dir: std::path::PathBuf) {
        if let Ok(mut g) = self.inner.paths.write() {
            *g = Some((base_dir, plugins_dir));
        }
    }

    pub fn paths(&self) -> Option<(std::path::PathBuf, std::path::PathBuf)> {
        self.inner.paths.read().ok().and_then(|g| g.clone())
    }

    pub fn set_command_prefix(&self, p: String) {
        if let Ok(mut g) = self.inner.command_prefix.write() {
            *g = p;
        }
    }

    pub fn command_prefix(&self) -> String {
        self.inner
            .command_prefix
            .read()
            .map(|g| g.clone())
            .unwrap_or_else(|_| "/".into())
    }

    /// 按模式注册一组指令。普通模式撞车则该条失败（保留原归属），
    /// 强制模式覆盖占用者。返回逐条结果与覆盖警告汇总。
    pub fn register_commands(
        &self,
        id: &str,
        entries: &[crate::proto::CommandEntry],
    ) -> (Vec<CommandRegResult>, Option<String>) {
        let mut results = Vec::with_capacity(entries.len());
        let mut warns: Vec<String> = Vec::new();
        for e in entries {
            let name = e.name().trim().trim_start_matches('/').to_lowercase();
            if name.is_empty() {
                continue;
            }
            let force = e.is_force();
            let owner = self.inner.commands.get(&name).map(|v| v.value().clone());
            let (status, by) = match owner.clone() {
                None => {
                    self.inner.commands.insert(name.clone(), id.to_string());
                    self.inner.command_modes.insert(name.clone(), force);
                    ("ok", None)
                }
                Some(ref old) if old == id => {
                    // 自己重复注册：视为成功并刷新模式
                    self.inner.command_modes.insert(name.clone(), force);
                    ("ok", None)
                }
                Some(old) => {
                    if force {
                        self.inner.commands.insert(name.clone(), id.to_string());
                        self.inner.command_modes.insert(name.clone(), force);
                        warns.push(format!(
                            "指令 /{} 原由插件 {old} 注册，已被插件 {id} 强制覆盖",
                            name
                        ));
                        ("overridden", Some(old))
                    } else {
                        ("conflict", Some(old))
                    }
                }
            };
            results.push(CommandRegResult {
                command: name,
                status: status.to_string(),
                by,
                force,
            });
        }
        let warn = if warns.is_empty() {
            None
        } else {
            Some(warns.join("；"))
        };
        (results, warn)
    }

    /// 运行时动态注册/注销指令（来自 command_register 帧）。
    pub fn command_register(&self, id: &str, req: &CommandRegister) -> CommandRegisterResp {
        let (mut results, warn) = self.register_commands(id, &req.commands);
        for name in &req.unregister {
            let name = name.trim().trim_start_matches('/').to_lowercase();
            if name.is_empty() {
                continue;
            }
            // 仅注销本插件持有的指令，避免误删被覆盖后归属他插件的指令
            let removed = self
                .inner
                .commands
                .get(name.as_str())
                .map(|v| v.value() == id)
                .unwrap_or(false);
            if removed {
                self.inner.commands.remove(name.as_str());
                self.inner.command_modes.remove(name.as_str());
            }
            results.push(CommandRegResult {
                command: name,
                status: if removed { "unregistered" } else { "not_owner" }.to_string(),
                by: None,
                force: false,
            });
        }
        CommandRegisterResp {
            r#type: "command_register_resp".into(),
            id: req.id.clone(),
            ok: true,
            results,
            warn,
            error: None,
        }
    }

    /// 查询指令列表：指令名（不含前缀）-> 插件 id，按指令名排序。
    pub fn command_list(&self, req: &CommandList) -> CommandListResp {
        let only = req.plugin_id.as_deref();
        let mut items: Vec<serde_json::Value> = self
            .inner
            .commands
            .iter()
            .filter(|e| only.map(|p| e.value() == p).unwrap_or(true))
            .map(|e| {
                serde_json::json!({
                    "command": e.key().clone(),
                    "plugin": e.value().clone(),
                })
            })
            .collect();
        items.sort_by(|a, b| {
            a.get("command")
                .and_then(|v| v.as_str())
                .cmp(&b.get("command").and_then(|v| v.as_str()))
        });
        CommandListResp {
            r#type: "command_list_resp".into(),
            id: req.id.clone(),
            ok: true,
            data: serde_json::json!({ "commands": items }),
        }
    }

    pub fn register(
        &self,
        reg: Register,
        out: mpsc::Sender<Envelope>,
    ) -> Result<RegisterReport, String> {
        // 能力位解析
        let caps = reg.capabilities.clone();
        let has = |c: &str| caps.iter().any(|x| x == c);
        if has(crate::proto::CAP_HTTP) {
            for r in &reg.routes.http {
                self.inner.http_routes.insert(r.clone(), reg.id.clone());
            }
            for r in &reg.routes.http_prefix {
                // 后缀模式：注册即覆盖子树——顶掉本前缀下的精确路由与更长的后缀前缀
                self.overlap_sub_routes(r);
                self.inner
                    .http_prefix_routes
                    .insert(r.clone(), reg.id.clone());
            }
            for r in &reg.routes.http_root {
                // 根路由：不覆盖已有路由，把自己置于最底层；已存在则跳过
                if !self.overlaps_existing(r) {
                    self.inner
                        .http_root_routes
                        .insert(r.clone(), reg.id.clone());
                }
            }
        }
        if has(crate::proto::CAP_WS) {
            for r in &reg.routes.ws {
                self.inner.ws_routes.insert(r.clone(), reg.id.clone());
            }
        }
        let mut report = RegisterReport {
            command_results: Vec::new(),
            warn: None,
        };
        if has(crate::proto::CAP_COMMAND) {
            let (results, warn) = self.register_commands(&reg.id, &reg.routes.command);
            report.command_results = results;
            report.warn = warn;
        }
        // adapter:<platform>
        for c in &caps {
            if let Some(p) = c.strip_prefix("adapter:") {
                self.inner.adapters.insert(p.to_string(), reg.id.clone());
            }
        }
        let client = Client {
            id: reg.id.clone(),
            caps,
            routes: reg.routes.clone(),
            platform: reg.platform.clone(),
            out,
        };
        self.inner.clients.insert(reg.id.clone(), client);
        log::emit(log::Ev::PluginRegistered {
            id: reg.id.clone(),
            capabilities: reg.capabilities.clone(),
        });
        Ok(report)
    }

    pub fn unregister(&self, id: &str) {
        if let Some((_, c)) = self.inner.clients.remove(id) {
            if c.caps.iter().any(|x| x == crate::proto::CAP_HTTP) {
                for r in &c.routes.http {
                    self.inner.http_routes.remove(r);
                }
                for r in &c.routes.http_prefix {
                    self.inner.http_prefix_routes.remove(r);
                }
                for r in &c.routes.http_root {
                    self.inner.http_root_routes.remove(r);
                }
            }
            if c.caps.iter().any(|x| x == crate::proto::CAP_WS) {
                for r in &c.routes.ws {
                    self.inner.ws_routes.remove(r);
                }
            }
            if c.caps.iter().any(|x| x == crate::proto::CAP_COMMAND) {
                for r in &c.routes.command {
                    let name = r.name().trim().trim_start_matches('/').to_lowercase();
                    // 只移除仍归属本插件的指令：覆盖后归属他插件的不动
                    let owned = self
                        .inner
                        .commands
                        .get(name.as_str())
                        .map(|v| v.value() == id)
                        .unwrap_or(false);
                    if owned {
                        self.inner.commands.remove(name.as_str());
                        self.inner.command_modes.remove(name.as_str());
                    }
                }
            }
            for capp in &c.caps {
                if let Some(p) = capp.strip_prefix("adapter:") {
                    self.inner.adapters.remove(p);
                }
            }
            log::emit(log::Ev::PluginUnregistered { id: id.to_string() });
        }
    }

    pub fn lookup_http(&self, path: &str) -> Option<String> {
        // 1) 精确优先
        if let Some(v) = self.inner.http_routes.get(path) {
            return Some(v.clone());
        }
        // 2) 后缀模式：最长前缀命中（贪婪，注册时已覆盖子路由）
        if let Some(v) = self.longest_prefix(&self.inner.http_prefix_routes, path) {
            return Some(v);
        }
        // 3) 根路由：最长前缀命中（兜底，最底层）
        if let Some(v) = self.longest_prefix(&self.inner.http_root_routes, path) {
            return Some(v);
        }
        None
    }

    /// 在给定前缀表中取命中 `path` 的最长前缀归属。
    fn longest_prefix(&self, table: &DashMap<String, String>, path: &str) -> Option<String> {
        let mut best: Option<(usize, String)> = None;
        for e in table.iter() {
            let prefix = e.key().as_str();
            if Self::prefix_hits(prefix, path) {
                let len = prefix.len();
                if best.as_ref().map(|(l, _)| len > *l).unwrap_or(true) {
                    best = Some((len, e.value().clone()));
                }
            }
        }
        best.map(|(_, v)| v)
    }

    /// 前缀是否命中路径：相等，或 path 以 `prefix/` 开头；根前缀 `/` 命中一切以 / 开头的路径。
    fn prefix_hits(prefix: &str, path: &str) -> bool {
        if path == prefix {
            return true;
        }
        if prefix == "/" {
            return path.starts_with('/');
        }
        let base = prefix.trim_end_matches('/');
        path.starts_with(&(base.to_string() + "/"))
    }

    /// 判断某前缀是否已被既有路由（精确 / 后缀 / 根路由）覆盖，供根路由注册时避让。
    fn overlaps_existing(&self, prefix: &str) -> bool {
        if self.inner.http_routes.contains_key(prefix) {
            return true;
        }
        if self.inner.http_prefix_routes.contains_key(prefix)
            || self.inner.http_root_routes.contains_key(prefix)
        {
            return true;
        }
        // 已有更具体的子路由也视为已覆盖（本前缀之下不重复占位）
        for e in self.inner.http_routes.iter() {
            if Self::prefix_hits(prefix, e.key().as_str()) {
                return true;
            }
        }
        false
    }

    /// 后缀模式注册时的覆盖：顶掉 `prefix` 之下的精确路由与更长的后缀前缀（不含根路由，
    /// 根路由永远在最底层，由 lookup 顺序保证被后缀遮蔽，无需删除）。
    fn overlap_sub_routes(&self, prefix: &str) {
        let sub = |key: &str| -> bool { key != prefix && Self::prefix_hits(prefix, key) };
        let mut del_exact = Vec::new();
        for e in self.inner.http_routes.iter() {
            if sub(e.key().as_str()) {
                del_exact.push(e.key().clone());
            }
        }
        for k in del_exact {
            self.inner.http_routes.remove(&k);
        }
        let mut del_prefix = Vec::new();
        for e in self.inner.http_prefix_routes.iter() {
            if sub(e.key().as_str()) {
                del_prefix.push(e.key().clone());
            }
        }
        for k in del_prefix {
            self.inner.http_prefix_routes.remove(&k);
        }
    }
    pub fn lookup_ws(&self, path: &str) -> Option<String> {
        self.inner.ws_routes.get(path).map(|v| v.clone())
    }
    pub fn lookup_command(&self, cmd: &str) -> Option<String> {
        self.inner.commands.get(cmd).map(|v| v.clone())
    }
    pub fn lookup_adapter(&self, platform: &str) -> Option<String> {
        self.inner.adapters.get(platform).map(|v| v.clone())
    }
    /// 任取一个 adapter（platform 省略时广播用）
    #[allow(dead_code)] // 预留：任取一个已连适配器
    pub fn any_adapter(&self) -> Option<String> {
        self.inner.adapters.iter().next().map(|v| v.clone())
    }

    /// 向指定插件发送一条消息。
    pub async fn send_to(&self, id: &str, env: Envelope) -> bool {
        if let Some(c) = self.inner.clients.get(id) {
            c.out.send(env).await.is_ok()
        } else {
            false
        }
    }

    /// 注册一个待关联请求，返回接收响应的 oneshot。
    #[allow(dead_code)] // 预留：请求-响应关联机制（当前走 bus.fulfill 唤醒）
    pub fn await_response(&self, id: String) -> oneshot::Receiver<Envelope> {
        let (tx, rx) = oneshot::channel();
        self.inner.pending.insert(id, tx);
        rx
    }

    /// 收到带 id 的响应时调用，唤醒等待者。
    pub fn fulfill(&self, id: &str, env: Envelope) {
        if let Some((_, tx)) = self.inner.pending.remove(id) {
            let _ = tx.send(env);
        }
    }

    #[allow(dead_code)] // 预留：WS 连接绑定（当前连接发送端由 server 直接持有）
    pub fn bind_ws_conn(&self, id: String, tx: mpsc::Sender<Envelope>) {
        self.inner.ws_conns.insert(id, tx);
    }
    #[allow(dead_code)] // 预留：与 bind_ws_conn 配对
    pub fn unbind_ws_conn(&self, id: &str) {
        self.inner.ws_conns.remove(id);
    }
    pub async fn set_action_sender(&self, tx: mpsc::Sender<(String, serde_json::Value)>) {
        *self.inner.action_tx.lock().await = Some(tx);
    }

    /// 注册一个根端点正向 WS 订阅者，返回其 OB11 帧接收端。插件 id 在 register 后绑定。
    pub fn ob11_sub_add(&self, owner: u64) -> mpsc::Receiver<serde_json::Value> {
        let (tx, rx) = mpsc::channel(256);
        self.inner.ob11_subs.insert(
            owner,
            Ob11Sub {
                plugin_id: String::new(),
                tx,
            },
        );
        rx
    }

    /// 连接 register 成功后，把该订阅者绑定到插件 id，供 command 归属判定。
    pub fn ob11_sub_bind(&self, owner: u64, plugin_id: &str) {
        if let Some(mut sub) = self.inner.ob11_subs.get_mut(&owner) {
            sub.plugin_id = plugin_id.to_string();
        }
    }

    /// 断开时移除该订阅者。
    pub fn ob11_sub_remove(&self, owner: u64) {
        self.inner.ob11_subs.remove(&owner);
    }

    /// 把适配器来的一帧原始 OB11 聚合广播给全部订阅插件。
    /// message 事件若命中已注册指令，则仅该指令 owner 那份在顶层附加 `command` 数组，
    /// 其余插件收到原样帧；非消息帧/未命中一律原样。满队列的慢插件直接跳过。
    pub fn broadcast_ob11(&self, frame: &serde_json::Value) {
        let mut command: Option<Vec<String>> = None;
        let mut owner: Option<String> = None;
        if frame.get("post_type").and_then(|p| p.as_str()) == Some("message") {
            let prefix = self.command_prefix();
            let text = crate::dispatch::extract_text(frame);
            let text = text.trim();
            if !prefix.is_empty() && text.starts_with(&prefix) {
                let tokens = crate::dispatch::shell_split(&text[prefix.len()..]);
                if let Some(first) = tokens.first() {
                    if let Some(o) = self.lookup_command(first) {
                        owner = Some(o);
                        command = Some(tokens);
                    }
                }
            }
        }
        for e in self.inner.ob11_subs.iter() {
            let sub = e.value();
            let is_owner = owner
                .as_deref()
                .map(|o| o == sub.plugin_id.as_str())
                .unwrap_or(false);
            let out = if is_owner {
                let mut p = frame.clone();
                if let (Some(c), serde_json::Value::Object(m)) = (&command, &mut p) {
                    m.insert(
                        "command".into(),
                        serde_json::to_value(c).unwrap_or(serde_json::Value::Null),
                    );
                }
                p
            } else {
                frame.clone()
            };
            let _ = sub.tx.try_send(out);
        }
    }

    /// 按连接 id 取该连接的发送端（插件 -> 客户端）。
    pub fn ws_conn_tx(&self, id: &str) -> Option<mpsc::Sender<Envelope>> {
        self.inner.ws_conns.get(id).map(|v| v.clone())
    }

    /// 插件 -> 客户端：把帧投递到对应 WS 连接。
    #[allow(dead_code)] // 预留：反向 WS 帧投递（当前走 send_to）
    pub async fn send_ws_frame(&self, _owner: &str, id: &str, env: Envelope) -> bool {
        if let Some(tx) = self.inner.ws_conns.get(id) {
            tx.send(env).await.is_ok()
        } else {
            false
        }
    }

    pub fn snapshot_commands(&self) -> HashMap<String, String> {
        self.inner
            .commands
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect()
    }

    /// 所有已注册插件 id。
    #[allow(dead_code)] // 预留：列出已连客户端
    pub fn client_ids(&self) -> Vec<String> {
        self.inner.clients.iter().map(|e| e.key().clone()).collect()
    }

    /// 把插件/主程序发出的 action 路由到适配器插件。
    /// 指定 platform 则发给对应 adapter；否则发给任一 adapter，或广播给所有客户端兜底。
    pub async fn emit_action(&self, env: crate::proto::ActionCall) {
        // 优先走已连接适配器连接的 action 发送通道（由 ob11 模块注册）
        if let Some(tx) = self.inner.action_tx.lock().await.as_ref() {
            let (echo, frame) = crate::ob11::build_action(&env);
            if tx.send((echo, frame)).await.is_ok() {
                return;
            }
        }
        let target = env.platform.as_deref().and_then(|p| self.lookup_adapter(p));
        if let Some(id) = target {
            let _ = self.send_to(&id, Envelope::Action(env)).await;
            return;
        }
        let adapters: Vec<String> = self
            .inner
            .clients
            .iter()
            .filter(|e| e.value().caps.iter().any(|c| c.starts_with("adapter:")))
            .map(|e| e.key().clone())
            .collect();
        if adapters.is_empty() {
            log::emit(log::Ev::NoAdapterDrop {
                action: env.action.clone(),
            });
            return;
        }
        for id in adapters {
            let _ = self.send_to(&id, Envelope::Action(env.clone())).await;
        }
    }
}
