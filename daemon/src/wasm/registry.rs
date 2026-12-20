//! 插件线程 ↔ 宿主 的跨线程桥梁。
//!
//! 背景：纯 Wasm 模型下，每个插件一个 Store，Store **不是 Send**（准确说 WasmPlugin
//! 被移进 `wasm-{id}` 线程），宿主线程拿不到 `&mut Store`，因此无法直接反调
//! `plugin_stop` / `plugin_reload` / 事件投递。
//!
//! 解法（两层）：
//! 1. **数据面**（事件 / HTTP 请求 / 返回值）→ [`PluginMailbox`] 队列，插件在 main 循环
//!    里 `poll_event` / `http_poll` 主动拉；宿主只往队列塞，不碰 Store。
//! 2. **控制面**（stop / reload）→ [`PluginCtl`]：`mpsc::channel` 的接收端进插件线程，
//!    插件在 main 循环的“安全点”调 `mlbot_ctl_poll`；宿主发送端调 [`PluginCtl::send`]。
//!    这样 stop/reload 在插件**自己让出**时执行，不会与正在进行的 wasm 调用冲突。
//!    若插件不配合（死循环），仍由 epoch 中断兜底（见 plugin.rs）。

use std::collections::{HashMap, VecDeque};
use super::router::Router;
use std::sync::{Mutex, OnceLock};

use super::host::PluginMailbox;

/// 控制面消息：宿主 → 插件线程。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CtlMsg {
    /// 请求插件优雅停止（插件应让 plugin_main 返回）
    Stop,
    /// 请求插件重载配置/状态（不碰代码）
    Reload,
}

/// 控制通道：发送端留宿主，接收端随 WasmPlugin 进插件线程。
pub type CtlTx = std::sync::mpsc::Sender<CtlMsg>;
pub type CtlRx = std::sync::mpsc::Receiver<CtlMsg>;

pub fn ctl_channel() -> (CtlTx, CtlRx) {
    std::sync::mpsc::channel()
}

/// 全局注册表：插件名 → 邮箱（宿主侧按名字投递事件/HTTP）。
fn mailboxes() -> &'static Mutex<HashMap<String, PluginMailbox>> {
    static MAP: OnceLock<Mutex<HashMap<String, PluginMailbox>>> = OnceLock::new();
    MAP.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 插件启动时登记邮箱（start_one 调）。
pub fn register_mailbox(name: &str, mb: PluginMailbox) {
    mailboxes().lock().unwrap().insert(name.to_string(), mb);
}

/// 插件停止时注销邮箱（drop Store 之后调）。
pub fn unregister_mailbox(name: &str) {
    mailboxes().lock().unwrap().remove(name);
}

/// 取某插件的邮箱（事件/HTTP 投递用；插件未运行返回 None）。
pub fn mailbox_of(name: &str) -> Option<PluginMailbox> {
    mailboxes().lock().unwrap().get(name).cloned()
}

/// bus 队列：目标插件名 → 收到的表(JSON)队列。host_bus_send 塞、插件 poll_bus 取。
fn bus_queues() -> &'static Mutex<HashMap<String, VecDeque<String>>> {
    static MAP: OnceLock<Mutex<HashMap<String, VecDeque<String>>>> = OnceLock::new();
    MAP.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 投递一条 bus 消息到目标插件（目标未运行也返回 Ok，消息静默丢弃）。
pub fn bus_deliver(to: &str, table_json: String) {
    let mut m = bus_queues().lock().unwrap();
    m.entry(to.to_string()).or_default().push_back(table_json);
}

/// 取一条 bus 消息（插件 poll_bus 调）。
pub fn bus_poll(name: &str) -> Option<String> {
    let mut m = bus_queues().lock().unwrap();
    m.get_mut(name).and_then(|q| q.pop_front())
}

/// 全部正在运行的插件名（广播事件用）。
pub fn all_plugin_names() -> Vec<String> {
    mailboxes().lock().unwrap().keys().cloned().collect()
}

// ==================== 指令表 & WS 路由表 ====================

/// 指令名 → 拥有者插件（force 覆盖）
fn commands() -> &'static Mutex<HashMap<String, String>> {
    static C: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    C.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Ok(是否覆盖了别人)，Err(已存在的拥有者)
pub fn try_register_command(cmd: &str, plugin: &str) -> Result<bool, String> {
    let mut m = commands().lock().unwrap();
    if let Some(old) = m.get(cmd) {
        if old == plugin { return Ok(false); }
        m.insert(cmd.into(), plugin.into()); return Ok(true);
    }
    m.insert(cmd.into(), plugin.into()); Ok(false)
}

pub fn unregister_plugin_all(plugin: &str) {
    unregister_commands(plugin);
    super::router::static_router().unregister_plugin(plugin);
    ws_r().unregister_plugin(plugin);
}

pub fn command_map() -> HashMap<String, String> { commands().lock().unwrap().clone() }

pub fn unregister_commands(plugin: &str) {
    let mut m = commands().lock().unwrap();
    m.retain(|_, v| v != plugin);
}

fn ws_r() -> &'static Router { static R: OnceLock<Router> = OnceLock::new(); R.get_or_init(Router::new) }
pub fn ws_router() -> &'static Router { ws_r() }

/// 全局 HTTP 路由表（services.rs 注册路由用）。
pub fn router() -> &'static Router { super::router::static_router() }
