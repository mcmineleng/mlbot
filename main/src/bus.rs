//! 总线：维护已注册插件客户端、路由表与请求关联（按 id 回包）。
//! 父为服务端、子为客户端，故用 pending map 以 uuid 关联请求/响应。

use crate::log;
use std::collections::HashMap;
use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::{mpsc, oneshot};

use crate::proto::{Envelope, Register, Routes};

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
    /// 平台 -> adapter 插件 id
    adapters: DashMap<String, String>,
    /// 请求关联
    pending: DashMap<String, oneshot::Sender<Envelope>>,
    /// WS 连接：conn id -> 该连接的回复通道（插件 -> 客户端）
    ws_conns: DashMap<String, mpsc::Sender<Envelope>>,
    /// 适配器（OB11）action 发送端：echo, action 帧
    action_tx: tokio::sync::Mutex<Option<mpsc::Sender<(String, serde_json::Value)>>>,
    /// 指令前缀（如 "/"），由配置注入，dispatch 命中内置指令时使用
    command_prefix: std::sync::RwLock<String>,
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
                adapters: DashMap::new(),
                pending: DashMap::new(),
                ws_conns: DashMap::new(),
                action_tx: tokio::sync::Mutex::new(None),
                command_prefix: std::sync::RwLock::new("/".into()),
            }),
        }
    }

    pub fn set_command_prefix(&self, p: String) {
        if let Ok(mut g) = self.inner.command_prefix.write() {
            *g = p;
        }
    }

    pub fn command_prefix(&self) -> String {
        self.inner.command_prefix.read().map(|g| g.clone()).unwrap_or_else(|_| "/".into())
    }

    pub fn register(&self, reg: Register, out: mpsc::Sender<Envelope>) -> Result<(), String> {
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
                self.inner.http_prefix_routes.insert(r.clone(), reg.id.clone());
            }
            for r in &reg.routes.http_root {
                // 根路由：不覆盖已有路由，把自己置于最底层；已存在则跳过
                if !self.overlaps_existing(r) {
                    self.inner.http_root_routes
                        .insert(r.clone(), reg.id.clone());
                }
            }
        }
        if has(crate::proto::CAP_WS) {
            for r in &reg.routes.ws {
                self.inner.ws_routes.insert(r.clone(), reg.id.clone());
            }
        }
        if has(crate::proto::CAP_COMMAND) {
            for c in &reg.routes.command {
                self.inner.commands.insert(c.clone(), reg.id.clone());
            }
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
        log::emit(log::Ev::PluginRegistered { id: reg.id.clone(), capabilities: reg.capabilities.clone() });
        Ok(())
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
                    self.inner.commands.remove(r);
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
        let sub = |key: &str| -> bool {
            key != prefix && Self::prefix_hits(prefix, key)
        };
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

    pub fn bind_ws_conn(&self, id: String, tx: mpsc::Sender<Envelope>) {
        self.inner.ws_conns.insert(id, tx);
    }
    pub fn unbind_ws_conn(&self, id: &str) {
        self.inner.ws_conns.remove(id);
    }
    pub async fn set_action_sender(&self, tx: mpsc::Sender<(String, serde_json::Value)>) {
        *self.inner.action_tx.lock().await = Some(tx);
    }

    /// 按连接 id 取该连接的发送端（插件 -> 客户端）。
    pub fn ws_conn_tx(&self, id: &str) -> Option<mpsc::Sender<Envelope>> {
        self.inner.ws_conns.get(id).map(|v| v.clone())
    }

    /// 插件 -> 客户端：把帧投递到对应 WS 连接。
    pub async fn send_ws_frame(&self, _owner: &str, id: &str, env: Envelope) -> bool {
        if let Some(tx) = self.inner.ws_conns.get(id) {
            tx.send(env).await.is_ok()
        } else {
            false
        }
    }

    pub fn snapshot_commands(&self) -> HashMap<String, String> {
        self.inner.commands.iter().map(|e| (e.key().clone(), e.value().clone())).collect()
    }

    /// 广播 OneBot v11 事件给所有声明 event 能力的插件。
    pub async fn broadcast_event(&self, env: crate::proto::EventDeliver) {
        let targets: Vec<String> = self
            .inner
            .clients
            .iter()
            .filter(|e| e.value().caps.iter().any(|c| c == crate::proto::CAP_EVENT))
            .map(|e| e.key().clone())
            .collect();
        for id in targets {
            let _ = self.send_to(&id, Envelope::Event(env.clone())).await;
        }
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
            log::emit(log::Ev::NoAdapterDrop { action: env.action.clone() });
            return;
        }
        for id in adapters {
            let _ = self.send_to(&id, Envelope::Action(env.clone())).await;
        }
    }
}
