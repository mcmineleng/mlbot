//! `HostServices` 的真实实现：把 wasm 宿主函数接到 daemon 既有存储（storage.rs）。
//!
//! scope 约定（对齐 ABI，register 不再传插件 id，故这里显式指定）：
//! - `"framework"`      → 配置读 config.toml；KV 落在 data/kv_storage/framework.kv
//! - `"plugin:<id>"`    → KV 落在 data/kv_storage/<id>.kv；配置读 config.toml 的 plugins.<id> 子树
//!
//! key 一律是点分路径（`a.b.c`），映射到嵌套 JSON / TOML。
//! 说明：本层只做“接通”，不做权限判断（实验期全权限）。

use std::path::PathBuf;

use serde_json::{Map, Value};

use super::host::HostServices;
use super::abi;
use crate::storage;

/// 真实宿主服务：持有配置目录 base_dir，所有 KV/config 落到既有存储。
pub struct RealServices {
    base_dir: PathBuf,
}

impl RealServices {
    pub fn new(base_dir: PathBuf) -> Self {
        Self { base_dir }
    }

    /// scope → KV 存储 id。framework 用固定 id；plugin:<id> 取 <id>；其它原样兜底。
    fn kv_id(scope: &str) -> String {
        if let Some(rest) = scope.strip_prefix("plugin:") {
            rest.to_string()
        } else if scope == "framework" {
            "framework".to_string()
        } else {
            // 容错：没带前缀就当插件 id 用
            scope.to_string()
        }
    }

    /// 点分 key → 路径数组。空串/空 → 空路径（表示整棵）。
    fn split_path(key: &str) -> Vec<String> {
        if key.trim().is_empty() {
            vec![]
        } else {
            key.split('.').filter(|s| !s.is_empty()).map(|s| s.to_string()).collect()
        }
    }

    /// 把点分 key + value 包成嵌套 JSON patch（供 kv_edit 的 edit 模式）。
    /// 例：key="a.b.c", val=1 → {"a":{"b":{"c":1}}}
    fn nest_patch(path: &[String], val: Value) -> Value {
        if path.is_empty() {
            return val;
        }
        let mut root = Value::Object(Map::new());
        let mut cur = &mut root;
        for (i, seg) in path.iter().enumerate() {
            let obj = cur.as_object_mut().unwrap();
            if i + 1 == path.len() {
                obj.insert(seg.clone(), val.clone());
            } else {
                obj.insert(seg.clone(), Value::Object(Map::new()));
                cur = obj.get_mut(seg).unwrap();
            }
        }
        root
    }
}

impl HostServices for RealServices {
    // ---------------- config（config.toml） ----------------
    fn config_get(&self, scope: &str, key: &str) -> Option<String> {
        let mut path = Self::split_path(key);
        // plugin:<id> 作用域：默认读 config.toml 的 plugins.<id>.<key>；
        // 若插件想读全局，可传 scope="framework"。
        if let Some(id) = scope.strip_prefix("plugin:") {
            let mut p = vec!["plugins".to_string(), id.to_string()];
            p.append(&mut path);
            path = p;
        }
        match storage::config_get(&self.base_dir, &path) {
            Ok(reply) => match reply.data {
                Some(Value::String(s)) => Some(s),
                Some(v) => Some(v.to_string()),
                None => None,
            },
            Err(_) => None,
        }
    }

    // ---------------- KV（data/kv_storage/<id>.kv，JSON） ----------------
    fn kv_get(&self, scope: &str, key: &str) -> Option<String> {
        let id = Self::kv_id(scope);
        let path = Self::split_path(key);
        match storage::kv_get(&self.base_dir, &id, &path) {
            Ok(reply) => match reply.data {
                Some(Value::Null) => None,
                Some(v) => Some(if v.is_string() { v.as_str().unwrap().to_string() } else { v.to_string() }),
                None => None,
            },
            Err(_) => None,
        }
    }

    fn kv_set(&self, scope: &str, key: &str, val: &str) -> anyhow::Result<()> {
        let id = Self::kv_id(scope);
        let path = Self::split_path(key);
        // val 先尝试当 JSON 解析（存结构化），失败则当纯字符串存
        let parsed = serde_json::from_str::<Value>(val).unwrap_or_else(|_| Value::String(val.to_string()));
        let patch = Self::nest_patch(&path, parsed);
        let ops = storage::Ops {
            edit: Some(&patch),
            add: None,
            remove: None,
        };
        storage::kv_edit(&self.base_dir, &id, &ops)
    }

    fn kv_del(&self, scope: &str, key: &str) -> anyhow::Result<()> {
        let id = Self::kv_id(scope);
        let path = Self::split_path(key);
        // remove patch： {a:{b:{c:null}}} 表示砍掉 a.b.c
        let patch = Self::nest_patch(&path, Value::Null);
        let ops = storage::Ops {
            edit: None,
            add: None,
            remove: Some(&patch),
        };
        storage::kv_edit(&self.base_dir, &id, &ops)
    }

    fn kv_list(&self, scope: &str, prefix: &str) -> Vec<String> {
        let id = Self::kv_id(scope);
        let root = match storage::kv_get(&self.base_dir, &id, &[]) {
            Ok(reply) => match reply.data {
                Some(Value::Object(m)) => Value::Object(m),
                _ => return vec![],
            },
            Err(_) => return vec![],
        };
        let mut out = Vec::new();
        collect_keys(&root, prefix, &mut out, String::new());
        out
    }

    // ---- 以下能力由 daemon 运行器接线；此处给可用默认，避免链接期缺符号 ----
    fn message_send(&self, msg: &abi::OutMessage) -> anyhow::Result<String> {
        let msg_id = crate::wasm::outbound::send_via_adapter(msg)?;
        let cap = super::store_query::ram_cap(&self.base_dir);
        if cap == 0 { super::store_query::record_send_passthrough(&self.base_dir, msg.umo.clone(), msg.message.clone(), Some(msg_id.clone())); }
        else { super::store_query::record_send(&self.base_dir, msg.umo.clone(), msg.message.clone(), Some(msg_id.clone()), None); }
        Ok(msg_id)
    }
    fn record_send(&self, rec: &abi::MsgStoreRecord) {
        match rec {
            abi::MsgStoreRecord::Receive(m) => super::store_query::record_receive(&self.base_dir, m.clone()),
            abi::MsgStoreRecord::Send(s) => super::store_query::record_send(&self.base_dir, s.umo.clone(), s.message.clone(), s.message_id.clone(), s.timestamp),
        }
    }
    fn log(&self, plugin: &str, level: &str, msg: &str) {
        self.log_ex(plugin, level, msg, "{}");
    }
    fn log_ex(&self, plugin: &str, level: &str, msg: &str, vars_json: &str) {
        let lvl = match level.to_ascii_lowercase().as_str() {
            "debug" | "trace" => crate::log::Level::Debug,
            "warn" | "warning" => crate::log::Level::Warn,
            "error" | "fatal" => crate::log::Level::Error,
            _ => crate::log::Level::Info,
        };
        let vars: Map<String, Value> =
            serde_json::from_str(vars_json).unwrap_or_default();
        let mut data = vars; // 落盘保留原始 ${var:xxx} 的 vars（msg 不展开）
        data.insert("_plugin".into(), Value::String(plugin.to_string()));
        crate::log::emit_plugin(
            crate::log::LogEntry {
                time: String::new(),
                time_zone: String::new(),
                level: lvl,
                source: String::new(), // emit_plugin 强制填 "mlbot"？不：source 由框架按插件 id 覆盖
                target: format!("plugin:{plugin}"),
                target_msg: None,
                msg: Some(msg.to_string()), // 原始 ${domain:key} 不在此展开
                data,
            },
            plugin,
        );
    }
    fn bus_send(&self, _from: &str, _to: &str, _table: &str) -> anyhow::Result<()> { Ok(()) }
    fn register(&self, plugin: &str, decl: &abi::RegisterDecl) -> abi::RegResult {
        // 指令注册：冲突检测走 registry（plugin_id → commands）
        let mut r = abi::RegResult { ok: true, conflict: None, overridden: false, by: None };
        for c in &decl.commands {
            match super::registry::try_register_command(c, plugin) {
                Ok(overridden) => { if overridden { r.overridden = true; } }
                Err(owner) => { r.ok = false; r.conflict = Some(c.clone()); r.by = Some(owner); break; }
            }
        }
        // HTTP/WS 路由注册
        let router = super::registry::router();
        for rt in &decl.http_routes {
            let k = match rt.kind.as_str() { "prefix" => super::router::Kind::Prefix, "root" => super::router::Kind::Root, _ => super::router::Kind::Exact };
            let m = if rt.mode.eq_ignore_ascii_case("force") { super::router::Mode::Force } else { super::router::Mode::Normal };
            if let Err(e) = router.register(&rt.path, k, m, plugin) { r.ok = false; r.conflict = Some(format!("http:{}", rt.path)); r.by = Some(e); }
        }
        for rt in &decl.ws_routes {
            let k = match rt.kind.as_str() { "prefix" => super::router::Kind::Prefix, "root" => super::router::Kind::Root, _ => super::router::Kind::Exact };
            let m = if rt.mode.eq_ignore_ascii_case("force") { super::router::Mode::Force } else { super::router::Mode::Normal };
            if let Err(e) = super::registry::ws_router().register(&rt.path, k, m, plugin) { r.ok = false; r.conflict = Some(format!("ws:{}", rt.path)); r.by = Some(e); }
        }
        super::store_query::init(&self.base_dir);
        r
    }
    fn ctrl_start(&self, _n: &str, _c: &str) -> anyhow::Result<()> { Ok(()) }
    fn ctrl_stop(&self, _n: &str) -> anyhow::Result<()> { Ok(()) }
    fn ctrl_reload(&self, _n: &str) -> anyhow::Result<()> { Ok(()) }
    fn ctrl_restart(&self, _n: &str) -> anyhow::Result<()> { Ok(()) }
    fn query_log(&self, _c: &abi::QueryCond) -> anyhow::Result<String> { Ok("[]".into()) }
    fn query_message(&self, _c: &abi::QueryCond) -> anyhow::Result<String> { Ok("[]".into()) }
    fn list_plugins(&self) -> String {
        serde_json::to_string(&super::registry::all_plugin_names()).unwrap_or_else(|_| "[]".into())
    }
    fn list_commands(&self) -> String {
        serde_json::to_string(&super::registry::command_map()).unwrap_or_else(|_| "{}".into())
    }
    fn list_routes(&self) -> String {
        serde_json::to_string(&super::registry::router().list()).unwrap_or_else(|_| "[]".into())
    }
    fn plugin_exec(&self, _t: &str, _w: &str) -> anyhow::Result<()> { Ok(()) }
    fn exec_self(&self, _p: &str, _a: &[String]) -> anyhow::Result<()> { Ok(()) }
}

/// 递归收集 KV 下的所有叶子键（点分），prefix 过滤前缀。
fn collect_keys(v: &Value, prefix: &str, out: &mut Vec<String>, cur: String) {
    match v {
        Value::Object(m) => {
            for (k, val) in m {
                let next = if cur.is_empty() { k.clone() } else { format!("{cur}.{k}") };
                if val.is_object() {
                    collect_keys(val, prefix, out, next);
                } else {
                    if prefix.is_empty() || next.starts_with(prefix) {
                        out.push(next);
                    }
                }
            }
        }
        _ => {
            if prefix.is_empty() || cur.starts_with(prefix) {
                out.push(cur);
            }
        }
    }
}
