//! 路由表：path → plugin 解析（HTTP/WS）。
//!
//! 语义（对齐 register 声明的 RouteDecl）：
//! - kind: exact（精确）| prefix（前缀贪婪，最长匹配）| root（根兜底，不覆盖已有）
//! - mode: normal（被占用则失败）| force（覆盖，回 warn）
//!
//! HTTP / WS：WASI 本身没有“把监听 socket 交给插件”的概念。宿主负责 listen/accept，
//!   命中路由后把请求交给插件的导出函数（`wasi:http/incoming-handler` 走 wasmtime-wasi；
//!   本表提供 path→plugin 的解析，具体调用由 server 侧完成）。
//! TCP / UDP：wasi:sockets 原生可用（插件直接用 std::net），无需本表；
//!   Wasmtime 28 默认允许 wasi:sockets 的 tcp/udp 创建，插件在 WasiCtx 下即可用。
//! UDS：wasi:sockets **不支持** sockaddr_un，只能走 tunnel：
//!   插件调 host_uds_open(path) 拿一个 handle，宿主持有真正的 UDS 连接；
//!   读写走 host_uds_send/recv（也可由插件把它绑到 WS：host_uds_ws_tunnel）。

use std::sync::{Arc, Mutex};

use serde::Serialize;

use super::abi::RouteDecl;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind { Exact, Prefix, Root }
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Mode { Normal, Force }

pub fn parse_kind(s: &str) -> Kind { match s { "prefix" => Kind::Prefix, "root" => Kind::Root, _ => Kind::Exact } }
pub fn parse_mode(s: &str) -> Mode { if s == "force" { Mode::Force } else { Mode::Normal } }

#[derive(Debug, Clone)]
pub struct Route { pub path: String, pub kind: Kind, pub mode: Mode, pub plugin: String }

#[derive(Debug, Clone, Serialize)]
pub struct RouteConflict { pub path: String, pub by: String }

#[derive(Default)]
struct Tables { http: Vec<Route>, ws: Vec<Route> }

/// 路由注册表（进程级，经 PluginManager 持有）
#[derive(Clone, Default)]
pub struct Router { inner: Arc<Mutex<Tables>> }

impl Router {
    pub fn new() -> Self { Self::default() }

    /// 插件 register 时批量声明。返回每条的冲突结果（ok/conflict/overridden/by）。
    pub fn register(&self, plugin: &str, decls: &[RouteDecl], ws: bool) -> Vec<super::abi::RegResult> {
        let mut t = self.inner.lock().unwrap();
        let table = if ws { &mut t.ws } else { &mut t.http };
        decls.iter().map(|d| {
            let kind = parse_kind(&d.kind); let mode = parse_mode(&d.mode);
            // root 不覆盖已有；exact/prefix 同 path 冲突时按 mode 决定
            if let Some(pos) = table.iter().position(|r| r.path == d.path && r.kind == kind) {
                let by = table[pos].plugin.clone();
                if by == plugin { return super::abi::RegResult { ok: true, conflict: None, overridden: false, by: None }; }
                if mode == Mode::Force && kind != Kind::Root {
                    table[pos] = Route { path: d.path.clone(), kind, mode, plugin: plugin.into() };
                    return super::abi::RegResult { ok: true, conflict: None, overridden: true, by: Some(by) };
                }
                return super::abi::RegResult { ok: false, conflict: Some(format!("{:?} {} 已被 {}", kind, d.path, by)), overridden: false, by: Some(by) };
            }
            table.push(Route { path: d.path.clone(), kind, mode, plugin: plugin.into() });
            super::abi::RegResult { ok: true, conflict: None, overridden: false, by: None }
        }).collect()
    }

    /// 插件卸载时清掉它的全部路由
    pub fn unregister_plugin(&self, plugin: &str) {
        let mut t = self.inner.lock().unwrap();
        t.http.retain(|r| r.plugin != plugin);
        t.ws.retain(|r| r.plugin != plugin);
    }

    /// 命中解析：exact > prefix(最长) > root。返回 (plugin, 剩余子路径)
    pub fn resolve(&self, path: &str, ws: bool) -> Option<(String, String)> {
        let t = self.inner.lock().unwrap();
        let table = if ws { &t.ws } else { &t.http };
        if let Some(r) = table.iter().find(|r| r.kind == Kind::Exact && r.path == path) {
            return Some((r.plugin.clone(), String::new()));
        }
        // (前缀长度, route, 剩余子路径)，取最长前缀
        let mut best: Option<(usize, &Route, String)> = None;
        for r in table.iter().filter(|r| r.kind == Kind::Prefix) {
            if let Some(rest) = path.strip_prefix(&r.path) {
                let l = r.path.len();
                let better = best.as_ref().map(|(n, _, _)| l > *n).unwrap_or(true);
                if better { best = Some((l, r, rest.to_string())); }
            }
        }
        if let Some((_, r, rest)) = best { return Some((r.plugin.clone(), rest)); }
        if let Some(r) = table.iter().find(|r| r.kind == Kind::Root) {
            return Some((r.plugin.clone(), path.to_string()));
        }
        None
    }

    pub fn list(&self) -> Vec<crate::wasm::abi::RouteDecl> {
        let t = self.inner.lock().unwrap();
        t.http.iter().chain(t.ws.iter()).map(|r| crate::wasm::abi::RouteDecl {
            path: r.path.clone(),
            kind: match r.kind { Kind::Exact => "exact", Kind::Prefix => "prefix", Kind::Root => "root" }.into(),
            mode: match r.mode { Mode::Normal => "normal", Mode::Force => "force" }.into(),
        }).collect()
    }
}

/// 全局 HTTP 路由表单例（进程级）。WS 表见 registry::ws_router。
pub fn static_router() -> &'static Router {
    static R: std::sync::OnceLock<Router> = std::sync::OnceLock::new();
    R.get_or_init(Router::new)
}