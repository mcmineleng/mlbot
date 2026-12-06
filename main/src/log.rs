//! 结构化日志。
//!
//! 事件在产生处被描述成 [`Ev`]（框架自带日志），或由插件经万能 socket 送来一个
//! [`LogEntry`]。两者最终都按启动模式渲染：
//! - [`Mode::Text`]：人类可读一行，写 stderr（可上色）；
//! - [`Mode::Json`]：一行 JSON `{"time","level","source","target"[,"msg"],"data"}`，写 stdout，不上色；
//! - [`Mode::Both`]：两边都写。
//!
//! 约定：
//! - `source` 标识来源，框架固定为 `"mlbot"`，插件用它自己的 id（因此不允许插件叫 mlbot）；
//! - `target` 是自由文本（任意内容），不再是 `mod::sub` 形式；
//! - 框架日志的 `msg` 由框架自己渲染（JSON 里不输出 msg）；
//! - 插件日志只有插件知道该渲染成什么文本，故插件必须带 `msg`，框架原样转发/渲染。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::RwLock;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum Level {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3,
}

impl Level {
    fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Mode {
    Text = 0,
    Json = 1,
    Both = 2,
}

static MODE: AtomicU8 = AtomicU8::new(Mode::Text as u8);
static MAX_LEVEL: AtomicU8 = AtomicU8::new(Level::Info as u8);
static USE_COLOR: AtomicBool = AtomicBool::new(false);

/// 框架日志的 source 固定值。插件不允许使用这个名字。
pub const FRAMEWORK_SOURCE: &str = "mlbot";

/// 一行结构化日志（也是万能 socket 上 `log` 帧的载荷）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub time: String,
    pub level: Level,
    pub source: String,
    pub target: String,
    /// 插件自行给出的 target 可读文本。框架不知道插件 target 该怎么渲染成人类可读形式，
    /// 所以由插件在发事件时一并带上；文本模式优先用它，缺省回退到 `target`。
    /// 框架日志不带该字段（框架自己有 target_zh 渲染）。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_text: Option<String>,
    /// 人类可读文本。框架日志 JSON 不输出（框架自行渲染）；插件日志必须带。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msg: Option<String>,
    #[serde(default)]
    pub data: Map<String, Value>,
}

/// 由启动参数初始化日志子系统，只调用一次。
pub fn init(json: bool, json_log: bool, use_color: bool, max_level: Level) {
    let mode = match (json, json_log) {
        (true, true) => Mode::Both,
        (true, false) => Mode::Json,
        _ => Mode::Text,
    };
    MODE.store(mode as u8, Ordering::Relaxed);
    MAX_LEVEL.store(max_level as u8, Ordering::Relaxed);
    USE_COLOR.store(use_color, Ordering::Relaxed);
}

/// 从 RUST_LOG 粗略推断最低级别，默认 info。
pub fn level_from_env() -> Level {
    let Ok(s) = std::env::var("RUST_LOG") else {
        return Level::Info;
    };
    let s = s.to_lowercase();
    if s.contains("debug") || s.contains("trace") {
        Level::Debug
    } else if s.contains("error") {
        Level::Error
    } else if s.contains("warn") {
        Level::Warn
    } else {
        Level::Info
    }
}

// ---------- ANSI 颜色 ----------
const C_RESET: &str = "\x1b[0m";
const C_DIM: &str = "\x1b[2m";
const C_GREEN: &str = "\x1b[32m";
const C_YELLOW: &str = "\x1b[33m";
const C_RED: &str = "\x1b[31m";

fn color_level(l: Level) -> &'static str {
    match l {
        Level::Info => C_GREEN,
        Level::Warn => C_YELLOW,
        Level::Error => C_RED,
        Level::Debug => "",
    }
}

/// 结构化事件（框架自带日志）。`target` 为自由文本，`text()` 为人类可读渲染。
pub enum Ev {
    // ---- main ----
    Boot { mlbot_socket: String, plugins_dir: String },
    UniversalListenFailed { uri: String, reason: String },
    HttpListen { uri: String },
    HttpListenFailed { uri: String, reason: String },
    HttpClose { uri: String },
    AdapterStartFailed { kind: String, uri: String, reason: String },
    ShutdownSignal,
    Reload { reason: String },
    ReloadFailed { reason: String },
    // ---- server ----
    UniversalListen { uri: String },
    UniversalClose { uri: String },
    PluginConnEnd { reason: String },
    // ---- ob11 ----
    ReverseListen { uri: String },
    ReverseListenFd { fd: i32, uri: String },
    ForwardConnect { uri: String },
    ForwardConnectFd { fd: i32, uri: String },
    AdapterConnected { connected: String, mode: String, temp_address: String },
    AdapterConnectedUds { uri: String },
    AdapterAuthFailed { peer: String, reason: String },
    AdapterAuthFailedUds { reason: String },
    AdapterHandshakeOk { peer: String },
    AdapterHandshakeOkUds,
    AdapterConnEnd { reason: String },
    AdapterHandshakeFailed { peer: String, reason: String },
    ForwardConnEnd { reason: String },
    ReconnectLater { uri: String },
    AdapterClosed { code: u16, uri: String },
    WsReadError { reason: String },
    NonJsonFrame { text: String },
    ActionRespNoEcho { text: String },
    MetaEvent { met: String, sub: String },
    NonMsgEvent { post: String },
    UnrecognizedFrame { text: String },
    // ---- plugin ----
    PluginStartFailed { id: String, reason: String },
    PluginStarted { id: String, dir: String },
    PluginStartNoPid,
    #[allow(dead_code)] // 预留：插件重启事件（随 restart_one 接线）
    PluginRestartDone { id: String, pid: u32 },
    #[allow(dead_code)] // 预留：插件重启事件（随 restart_one 接线）
    PluginRestartNoPid { id: String },
    #[allow(dead_code)] // 预留：插件重启事件（随 restart_one 接线）
    PluginRestartCmdFailed { id: String, reason: String },
    // ---- bus / codec / config / http ----
    PluginRegistered { id: String, capabilities: Vec<String> },
    PluginUnregistered { id: String },
    NoAdapterDrop { action: String },
    BadFrame { reason: String, line: String },
    ReadConnEnd { reason: String },
    SerializeFailed { reason: String },
    EnvUnset { name: String },
    PluginsFileMissing { path: String },
    WsUpgrade { path: String, owner: String },
    HttpConnError { local: String, reason: String },
    PluginHttpReady { id: String, sock: String, ws: bool },
    PluginHttpNotReady { id: String },
    WsProxyFailed { path: String, reason: String },
    // ---- install ----
    PluginInstallExtracted { zip: String, tmp: String },
    PluginInstallScript { id: String, script: String },
    PluginInstallDone { id: String, dir: String },
    PluginInstallFailed { reason: String },
    Panic { reason: String },
    Fatal { reason: String },
}

impl Ev {
    pub fn level(&self) -> Level {
        use Ev::*;
        match self {
            Boot { .. } | UniversalListen { .. } | ReverseListen { .. } | ReverseListenFd { .. }
            | ForwardConnect { .. } | ForwardConnectFd { .. } | AdapterConnected { .. }
            | AdapterConnectedUds { .. } | AdapterHandshakeOk { .. } | AdapterHandshakeOkUds
            | ReconnectLater { .. } | ShutdownSignal | Reload { .. }
            | UniversalClose { .. } | HttpClose { .. }
            | PluginStarted { .. }
            | PluginRestartDone { .. } | PluginRegistered { .. } | PluginUnregistered { .. }
            | ReadConnEnd { .. } | WsUpgrade { .. } | HttpListen { .. }
            | PluginInstallExtracted { .. } | PluginInstallScript { .. } | PluginInstallDone { .. } => Level::Info,
            NonJsonFrame { .. } | ActionRespNoEcho { .. } | MetaEvent { .. }
            | NonMsgEvent { .. } | UnrecognizedFrame { .. } | PluginConnEnd { .. } => Level::Debug,
            Fatal { .. } => Level::Error,
            _ => Level::Warn,
        }
    }

    /// 自由文本 target（不再是 mod::sub 形式）。
    pub fn target(&self) -> &'static str {
        use Ev::*;
        match self {
            Boot { .. } | ShutdownSignal | Reload { .. } | ReloadFailed { .. } => "boot",
            UniversalListen { .. } | UniversalListenFailed { .. } | UniversalClose { .. } => "socket",
            HttpListen { .. } | HttpListenFailed { .. } | HttpClose { .. } | WsUpgrade { .. } | HttpConnError { .. } => "http",
            AdapterStartFailed { .. } | ReverseListen { .. } | ReverseListenFd { .. }
            | ForwardConnect { .. } | ForwardConnectFd { .. } | AdapterConnected { .. }
            | AdapterConnectedUds { .. } | AdapterAuthFailed { .. } | AdapterAuthFailedUds { .. }
            | AdapterHandshakeOk { .. } | AdapterHandshakeOkUds | AdapterConnEnd { .. }
            | AdapterHandshakeFailed { .. } | ForwardConnEnd { .. } | ReconnectLater { .. }
            | AdapterClosed { .. } | WsReadError { .. } | NonJsonFrame { .. }
            | ActionRespNoEcho { .. } | MetaEvent { .. } | NonMsgEvent { .. }
            | UnrecognizedFrame { .. } => "adapter",
            PluginStartFailed { .. } | PluginStarted { .. } | PluginStartNoPid
            | PluginRestartDone { .. } | PluginRestartNoPid { .. }
            | PluginRestartCmdFailed { .. }
            | PluginInstallExtracted { .. } | PluginInstallScript { .. } | PluginInstallDone { .. }
            | PluginInstallFailed { .. } => "plugin",
            PluginRegistered { .. } | PluginUnregistered { .. } | NoAdapterDrop { .. } => "bus",
            BadFrame { .. } | ReadConnEnd { .. } | SerializeFailed { .. } => "codec",
            EnvUnset { .. } | PluginsFileMissing { .. } => "config",
            PluginConnEnd { .. } => "socket",
            PluginHttpReady { .. } | PluginHttpNotReady { .. } | WsProxyFailed { .. } => "http",
            Panic { .. } | Fatal { .. } => "panic",
        }
    }

    /// 文本模式的中文 target（JSON 仍用 ASCII 的 `target()`）。
    /// 框架自身事件显示中文；插件日志的 target 由插件自己给，框架不翻译。
    pub fn target_zh(&self) -> &'static str {
        use Ev::*;
        match self {
            Boot { .. } | ShutdownSignal | Reload { .. } | ReloadFailed { .. } => "启动",
            UniversalListen { .. } | UniversalListenFailed { .. } | UniversalClose { .. } | PluginConnEnd { .. } => "框架通信Socket",
            HttpListen { .. } | HttpListenFailed { .. } | HttpClose { .. } | WsUpgrade { .. } | HttpConnError { .. } => "http",
            AdapterStartFailed { .. } | ReverseListen { .. } | ReverseListenFd { .. }
            | ForwardConnect { .. } | ForwardConnectFd { .. } | AdapterConnected { .. }
            | AdapterConnectedUds { .. } | AdapterAuthFailed { .. } | AdapterAuthFailedUds { .. }
            | AdapterHandshakeOk { .. } | AdapterHandshakeOkUds | AdapterConnEnd { .. }
            | AdapterHandshakeFailed { .. } | ForwardConnEnd { .. } | ReconnectLater { .. }
            | AdapterClosed { .. } | WsReadError { .. } | NonJsonFrame { .. }
            | ActionRespNoEcho { .. } | MetaEvent { .. } | NonMsgEvent { .. }
            | UnrecognizedFrame { .. } => "适配器",
            PluginStartFailed { .. } | PluginStarted { .. } | PluginStartNoPid
            | PluginRestartDone { .. } | PluginRestartNoPid { .. }
            | PluginRestartCmdFailed { .. }
            | PluginInstallExtracted { .. } | PluginInstallScript { .. } | PluginInstallDone { .. }
            | PluginInstallFailed { .. } => "插件",
            PluginRegistered { .. } | PluginUnregistered { .. } | NoAdapterDrop { .. } => "总线",
            BadFrame { .. } | ReadConnEnd { .. } | SerializeFailed { .. } => "编解码",
            EnvUnset { .. } | PluginsFileMissing { .. } => "配置",
            PluginHttpReady { .. } | PluginHttpNotReady { .. } | WsProxyFailed { .. } => "http",
            Panic { .. } | Fatal { .. } => "异常",
        }
    }

    /// 人类可读文本（仅 Text 模式用；JSON 不输出 msg）。
    pub fn text(&self) -> String {
        use Ev::*;
        match self {
            Boot { mlbot_socket, plugins_dir } =>
                format!("框架启动；MLBOT_SOCKET={mlbot_socket}  插件目录={plugins_dir}"),
            UniversalListenFailed { uri, reason } => format!("框架通信 Socket {uri} 监听失败: {reason}"),
            HttpListen { uri } => format!("HTTP 监听: {uri}"),
            HttpListenFailed { uri, reason } => format!("HTTP {uri} 监听失败: {reason}"),
            AdapterStartFailed { kind, uri, reason } => format!("适配器 {kind} {uri} 失败: {reason}"),
            ShutdownSignal => "收到退出信号，优雅关闭插件…".into(),
            Reload { reason } => format!("收到 SIGHUP，重载配置：{reason}"),
            ReloadFailed { reason } => format!("重载配置失败，沿用旧配置：{reason}"),
            UniversalClose { uri } => format!("框架通信 Socket 关闭监听: {uri}"),
            HttpClose { uri } => format!("HTTP 关闭监听: {uri}"),
            UniversalListen { uri } => format!("框架通信 Socket 监听: {uri}"),
            PluginConnEnd { reason } => format!("插件连接结束: {reason}"),
            ReverseListen { uri } => format!("OneBot v11 反向 WS 监听 {uri}"),
            ReverseListenFd { fd, uri } => format!("OneBot v11 反向 WS 监听 fd:{fd} ({uri})"),
            ForwardConnect { uri } => format!("OneBot v11 正向 WS 连接 {uri}"),
            ForwardConnectFd { fd, uri } => format!("OneBot v11 正向 WS 连接 fd:{fd} ({uri})"),
            AdapterConnected { connected, mode, temp_address } =>
                format!("适配器已连入: {temp_address} ({connected}) mode={mode}"),
            AdapterConnectedUds { uri } => format!("适配器已连入: uds ({uri})"),
            AdapterAuthFailed { peer, reason } => format!("适配器鉴权失败 {peer}: {reason}"),
            AdapterAuthFailedUds { reason } => format!("适配器鉴权失败 uds: {reason}"),
            AdapterHandshakeOk { peer } => format!("适配器握手通过 {peer}"),
            AdapterHandshakeOkUds => "适配器握手通过 uds".into(),
            AdapterConnEnd { reason } => format!("适配器连接结束: {reason}"),
            AdapterHandshakeFailed { peer, reason } => format!("适配器握手失败 {peer}: {reason}"),
            ForwardConnEnd { reason } => format!("正向 WS 连接结束: {reason}"),
            ReconnectLater { uri } => format!("2s 后重连 {uri}"),
            AdapterClosed { code, uri } => format!("适配器关闭连接 code={code} ({uri})"),
            WsReadError { reason } => format!("WS 读错误: {reason}"),
            NonJsonFrame { text } => format!("非 JSON 帧，忽略: {text}"),
            ActionRespNoEcho { text } => format!("动作响应（无匹配 echo）: {text}"),
            MetaEvent { met, sub } => format!("meta_event {met}/{sub}"),
            NonMsgEvent { post } => format!("非消息事件 post_type={post}，忽略"),
            UnrecognizedFrame { text } => format!("未识别帧: {text}"),
            PluginStartFailed { id, reason } => format!("插件 {id} 启动失败: {reason}"),
            PluginStarted { id, dir } => format!("插件已启动: {id} (dir={dir})"),
            PluginStartNoPid =>
                "插件 start 命令已退出但未回传 PID，无法定位插件进程（如需请在脚本末尾 echo 守护进程 PID）".into(),
            PluginRestartDone { id, pid } => format!("插件 {id} 重启完成，新 PID={pid}"),
            PluginRestartNoPid { id } =>
                format!("插件 {id} 的 restart 命令未回传有效 PID，后续 stop/reload 可能无法定位进程"),
            PluginRestartCmdFailed { id, reason } => format!("插件 {id} restart 命令执行失败: {reason}"),
            PluginRegistered { id, capabilities } => format!("插件已注册: {id} caps={:?}", capabilities),
            PluginUnregistered { id } => format!("插件已注销: {id}"),
    PluginHttpReady { id, sock, ws } => format!("插件 HTTP 已就绪: {id} sock={sock} ws={ws}"),
    PluginHttpNotReady { id } => format!("插件 {id} 尚未上报 http_ready，请求暂不转发"),
    WsProxyFailed { path, reason } => format!("WS 反代连接失败 {path}: {reason}"),
            PluginInstallExtracted { zip, tmp } => format!("插件包已解压: {zip} -> {tmp}"),
            PluginInstallScript { id, script } => format!("插件 {id} 执行安装脚本: {script}"),
            PluginInstallDone { id, dir } => format!("插件已安装: {id} (dir={dir})"),
            PluginInstallFailed { reason } => format!("插件安装失败: {reason}"),
            NoAdapterDrop { action } => format!("无可用适配器，action {action} 被丢弃"),
            BadFrame { reason, line } => format!("非法帧忽略: {reason} line={line}"),
            ReadConnEnd { reason } => format!("读连接结束: {reason}"),
            SerializeFailed { reason } => format!("序列化失败: {reason}"),
            EnvUnset { name } => format!("环境变量 {name} 未设置，展开为空"),
            PluginsFileMissing { path } => format!("未找到 {path}，按空插件列表启动（无插件运行）"),
            WsUpgrade { path, owner } => format!("WS 升级转发 {path} -> {owner}"),
            HttpConnError { local, reason } => format!("HTTP 连接异常 ({local}): {reason}"),
            Panic { reason } => format!("程序异常（panic）: {reason}"),
            Fatal { reason } => format!("运行失败: {reason}"),
        }
    }

    /// 结构化 data（JSON 模式用）。每种事件字段不同。
    pub fn data(&self) -> Map<String, Value> {
        use Ev::*;
        let mut m = Map::new();
        macro_rules! put {
            ($($k:ident = $v:expr),* $(,)?) => {{ $( m.insert(stringify!($k).into(), json_val($v)); )* }};
        }
        match self {
            Boot { mlbot_socket, plugins_dir } => put! { mlbot_socket = mlbot_socket.clone(), plugins_dir = plugins_dir.clone() },
            UniversalListenFailed { uri, reason } => put! { uri = uri.clone(), reason = reason.clone() },
            HttpListen { uri } => put! { uri = uri.clone() },
            HttpListenFailed { uri, reason } => put! { uri = uri.clone(), reason = reason.clone() },
            AdapterStartFailed { kind, uri, reason } => put! { kind = kind.clone(), uri = uri.clone(), reason = reason.clone() },
            ShutdownSignal => {}
            Reload { reason } => put! { reason = reason.clone() },
            ReloadFailed { reason } => put! { reason = reason.clone() },
            UniversalClose { uri } => put! { uri = uri.clone() },
            HttpClose { uri } => put! { uri = uri.clone() },
            UniversalListen { uri } => put! { uri = uri.clone() },
            PluginConnEnd { reason } => put! { reason = reason.clone() },
            ReverseListen { uri } => put! { uri = uri.clone() },
            ReverseListenFd { fd, uri } => put! { fd = *fd, uri = uri.clone() },
            ForwardConnect { uri } => put! { uri = uri.clone() },
            ForwardConnectFd { fd, uri } => put! { fd = *fd, uri = uri.clone() },
            AdapterConnected { connected, mode, temp_address } => put! { connected = connected.clone(), mode = mode.clone(), temp_address = temp_address.clone() },
            AdapterConnectedUds { uri } => put! { uri = uri.clone() },
            AdapterAuthFailed { peer, reason } => put! { peer = peer.clone(), reason = reason.clone() },
            AdapterAuthFailedUds { reason } => put! { reason = reason.clone() },
            AdapterHandshakeOk { peer } => put! { peer = peer.clone() },
            AdapterHandshakeOkUds => {}
            AdapterConnEnd { reason } => put! { reason = reason.clone() },
            AdapterHandshakeFailed { peer, reason } => put! { peer = peer.clone(), reason = reason.clone() },
            ForwardConnEnd { reason } => put! { reason = reason.clone() },
            ReconnectLater { uri } => put! { uri = uri.clone() },
            AdapterClosed { code, uri } => put! { code = *code, uri = uri.clone() },
            WsReadError { reason } => put! { reason = reason.clone() },
            NonJsonFrame { text } => put! { text = text.clone() },
            ActionRespNoEcho { text } => put! { text = text.clone() },
            MetaEvent { met, sub } => put! { met = met.clone(), sub = sub.clone() },
            NonMsgEvent { post } => put! { post = post.clone() },
            UnrecognizedFrame { text } => put! { text = text.clone() },
            PluginStartFailed { id, reason } => put! { id = id.clone(), reason = reason.clone() },
            PluginStarted { id, dir } => put! { id = id.clone(), dir = dir.clone() },
            PluginStartNoPid => {}
            PluginRestartDone { id, pid } => put! { id = id.clone(), pid = *pid },
            PluginRestartNoPid { id } => put! { id = id.clone() },
            PluginRestartCmdFailed { id, reason } => put! { id = id.clone(), reason = reason.clone() },
            PluginRegistered { id, capabilities } => {
                put! { id = id.clone() };
                m.insert("capabilities".into(), Value::Array(capabilities.iter().cloned().map(Value::String).collect()));
            }
            PluginUnregistered { id } => put! { id = id.clone() },
            NoAdapterDrop { action } => put! { action = action.clone() },
            BadFrame { reason, line } => put! { reason = reason.clone(), line = line.clone() },
            ReadConnEnd { reason } | SerializeFailed { reason } => put! { reason = reason.clone() },
            EnvUnset { name } => put! { name = name.clone() },
            PluginsFileMissing { path } => put! { path = path.clone() },
            WsUpgrade { path, owner } => put! { path = path.clone(), owner = owner.clone() },
            HttpConnError { local, reason } => put! { local = local.clone(), reason = reason.clone() },
            Panic { reason } | Fatal { reason } => put! { reason = reason.clone() },
            PluginHttpReady { id, sock, ws } => put! { id = id.clone(), sock = sock.clone(), ws = *ws },
            PluginHttpNotReady { id } => put! { id = id.clone() },
            WsProxyFailed { path, reason } => put! { path = path.clone(), reason = reason.clone() },
        PluginInstallExtracted { zip, tmp } => put! { zip = zip.clone(), tmp = tmp.clone() },
        PluginInstallScript { id, script } => put! { id = id.clone(), script = script.clone() },
        PluginInstallDone { id, dir } => put! { id = id.clone(), dir = dir.clone() },
        PluginInstallFailed { reason } => put! { reason = reason.clone() },
        }
        m
    }
}

fn json_val(v: impl Into<Value>) -> Value {
    v.into()
}

// ---------- 历史日志环形缓冲（供框架通信 socket 的 log_query 接口查询） ----------

/// 最多保留的历史条数（超出丢弃最旧）。
const RING_CAP: usize = 2000;

/// 以**插入顺序（≈时间正序）**保存的历史日志。存的是 --json 同款结构的对象，
/// 框架日志也会补上 `msg`（用 Ev::text 渲染）与 `target`，方便接口直接返回。
static RING: RwLock<VecDeque<Value>> = RwLock::new(VecDeque::new());

fn ring_push(entry: Value) {
    if let Ok(mut guard) = RING.write() {
        if guard.len() >= RING_CAP {
            guard.pop_front();
        }
        guard.push_back(entry);
    }
}

/// 组装一条落地日志对象（--json 同款：time/level/source/target[/target_text]/msg/data）。
/// 框架事件没有 msg，这里用其文本渲染补上，保证接口返回的每条都带 msg。
fn entry_obj(time: String, lvl: Level, source: &str, target: &str, target_text: Option<&str>, msg: Option<&str>, data: Map<String, Value>) -> Value {
    let mut m = Map::new();
    m.insert("time".into(), Value::String(time));
    m.insert("level".into(), Value::String(lvl.as_str().into()));
    m.insert("source".into(), Value::String(source.into()));
    m.insert("target".into(), Value::String(target.into()));
    if let Some(tt) = target_text {
        if !tt.is_empty() {
            m.insert("target_text".into(), Value::String(tt.into()));
        }
    }
    if let Some(msg) = msg {
        m.insert("msg".into(), Value::String(msg.into()));
    }
    m.insert("data".into(), Value::Object(data));
    Value::Object(m)
}

/// 日志查询参数（由 proto::LogQuery 转来，避免 log 反向依赖 proto）。
#[derive(Debug, Clone, Default)]
pub struct LogFilter {
    pub latest: Option<usize>,
    pub earliest: Option<usize>,
    pub from: Option<usize>,
    pub to: Option<usize>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub min_level: Option<String>,
    pub source: Option<String>,
    pub target: Option<String>,
    pub asc: bool,
}

fn level_ge(entry_level: &str, min: &str) -> bool {
    let rank = |s: &str| match s {
        "debug" => 0,
        "info" => 1,
        "warn" => 2,
        "error" => 3,
        _ => 1,
    };
    rank(entry_level) >= rank(min)
}

/// 按过滤条件查询历史日志，返回符合 --json 格式的条目数组。
/// 顺序：先按时间正序编号，做区间/时间/级别/来源/target 过滤，再按 asc 决定正序或倒序。
pub fn query_logs(f: &LogFilter) -> Vec<Value> {
    let guard = match RING.read() {
        Ok(g) => g,
        Err(_) => return Vec::new(),
    };
    // 时间正序（VecDeque 本身就是插入顺序）
    let mut items: Vec<Value> = guard.iter().cloned().collect();
    drop(guard);

    // 过滤：since / until（RFC3339 字符串可直接字典序比较，同格式同长度前提下可靠）
    if let Some(since) = f.since.as_deref() {
        items.retain(|v| v.get("time").and_then(|t| t.as_str()).map(|t| t >= since).unwrap_or(false));
    }
    if let Some(until) = f.until.as_deref() {
        items.retain(|v| v.get("time").and_then(|t| t.as_str()).map(|t| t <= until).unwrap_or(false));
    }
    if let Some(min) = f.min_level.as_deref() {
        items.retain(|v| v.get("level").and_then(|l| l.as_str()).map(|l| level_ge(l, min)).unwrap_or(false));
    }
    if let Some(src) = f.source.as_deref() {
        items.retain(|v| v.get("source").and_then(|s| s.as_str()) == Some(src));
    }
    if let Some(tgt) = f.target.as_deref() {
        items.retain(|v| v.get("target").and_then(|t| t.as_str()) == Some(tgt));
    }

    // 下标区间 [from, to]（在时间正序、过滤后的序列上取）
    if f.from.is_some() || f.to.is_some() {
        let start = f.from.unwrap_or(0);
        let end = f.to.unwrap_or(items.len().saturating_sub(1));
        let n = items.len();
        let start = start.min(n);
        let end = end.min(n.saturating_sub(1)).max(start);
        items = items[start..=end].to_vec();
    } else if let Some(n) = f.earliest {
        items.truncate(n.min(items.len()));
    } else {
        let n = f.latest.unwrap_or(crate::proto::DEFAULT_LOG_LIMIT);
        if items.len() > n {
            let split = items.len() - n;
            items = items.split_off(split);
        }
    }

    if !f.asc {
        items.reverse();
    }
    items
}

/// 生成 RFC3339 时间戳（亚秒 2 位厘秒）。
/// 用 chrono 的 `Local::now()` 读系统本地时区（含 DST），全平台通用：
/// Windows 走 Win32 API、Linux/macOS/BSD 走 localtime_r/iana-time-zone。
/// 输出形如 `2026-12-06T09:13:58.89+08:00`；本地时区取不到时回退到 UTC（`...Z`）。
/// 全程不 panic（否则 panic hook 里再打日志会二次 panic 直接 abort）。
/// 人类可读文本用的本地时间戳（不带时区后缀、精确到秒），形如 `2026-12-06T09:13:58`。
/// 同样读系统本地时区（含 DST），只是省略亚秒和 `±HH:MM`——终端里人眼看没必要。
fn local_now_text() -> String {
    use chrono::offset::Local;
    use chrono::{Datelike, Timelike};
    let local = Local::now();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        local.year(),
        local.month(),
        local.day(),
        local.hour(),
        local.minute(),
        local.second(),
    )
}

/// JSON 用的 RFC3339 时间戳（带时区后缀），形如 `2026-12-06T09:13:58.89+08:00`。
/// 用 chrono 的 `Local::now()` 读系统本地时区（含 DST），全平台通用：
/// Windows 走 Win32 API、Linux/macOS/BSD 走 localtime_r/iana-time-zone。
/// 本地时区取不到时回退到 UTC（`...Z`）。全程不 panic（否则 panic hook 里再打日志会二次 panic 直接 abort）。
fn iso_now() -> String {
    use chrono::offset::Local;
    use chrono::{Datelike, Timelike};
    let local = Local::now();
    let centis = local.timestamp_subsec_millis() / 10; // 亚秒只保留厘秒（2 位）
    let off = local.offset().local_minus_utc(); // 本地相对 UTC 的秒数（东为正）
    let sign = if off >= 0 { '+' } else { '-' };
    let offa = off.unsigned_abs();
    let oh = offa / 3600;
    let om = (offa % 3600) / 60;
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:02}{}{:02}:{:02}",
        local.year(),
        local.month(),
        local.day(),
        local.hour(),
        local.minute(),
        local.second(),
        centis,
        sign,
        oh,
        om
    )
}

/// 文本行渲染（stderr）。
fn print_text(time: &str, lvl: Level, target: &str, msg: &str) {
    if USE_COLOR.load(Ordering::Relaxed) {
        let c = color_level(lvl);
        eprintln!("{C_DIM}{time}{C_RESET} {c}{:>5}{C_RESET} {C_DIM}{target}{C_RESET}: {msg}",
            lvl.as_str());
    } else {
        eprintln!("{time} {} {target}: {msg}", lvl.as_str());
    }
}

/// JSON 行渲染（stdout）。msg 为 None 时不输出该字段。
fn print_json(entry: &LogEntry) {
    if let Ok(s) = serde_json::to_string(entry) {
        println!("{s}");
    }
}

/// 发出一条框架结构化事件。
pub fn emit(ev: Ev) {
    let mode = MODE.load(Ordering::Relaxed);
    let lvl = ev.level();
    if (lvl as u8) < MAX_LEVEL.load(Ordering::Relaxed) {
        return;
    }
    if mode == Mode::Text as u8 || mode == Mode::Both as u8 {
        print_text(&local_now_text(), lvl, ev.target_zh(), &ev.text());
    }
    let json_mode = mode == Mode::Json as u8 || mode == Mode::Both as u8;
    if json_mode {
        let entry = LogEntry {
            time: iso_now(),
            level: lvl,
            source: FRAMEWORK_SOURCE.into(),
            target: ev.target().into(),
            target_text: None,
            msg: None,
            data: ev.data(),
        };
        print_json(&entry);
    }
    // 无论何种模式都留历史：补上 msg（框架文本渲染）后入环。
    // JSON 模式用带时区的 iso 时间（与 --json 输出一致），文本模式用本地时间文本。
    let time = if json_mode { iso_now() } else { local_now_text() };
    let obj = entry_obj(time, lvl, FRAMEWORK_SOURCE, ev.target(), None, Some(&ev.text()), ev.data());
    ring_push(obj);
}

/// 渲染一条来自插件的日志（经万能 socket 收到）。插件已带 msg。
/// 若插件自称 source=mlbot 会被拒绝（保留给框架）。
pub fn emit_plugin(mut entry: LogEntry) {
    if entry.source == FRAMEWORK_SOURCE {
        return;
    }
    let mode = MODE.load(Ordering::Relaxed);
    if (entry.level as u8) < MAX_LEVEL.load(Ordering::Relaxed) {
        return;
    }
    if entry.time.is_empty() {
        entry.time = iso_now();
    }
    if mode == Mode::Text as u8 || mode == Mode::Both as u8 {
        let msg = entry.msg.clone().unwrap_or_default();
        let target_disp = entry.target_text.as_deref().unwrap_or(&entry.target);
        print_text(&entry.time, entry.level, target_disp, &msg);
    }
    if mode == Mode::Json as u8 || mode == Mode::Both as u8 {
        print_json(&entry);
    }
    // 入环（插件已带 msg / target_text）
    let obj = entry_obj(
        entry.time.clone(),
        entry.level,
        &entry.source,
        &entry.target,
        entry.target_text.as_deref(),
        entry.msg.as_deref(),
        entry.data.clone(),
    );
    ring_push(obj);
}

/// 安装 panic hook：任何 panic（含 TCP/UDS 绑定、各种奇怪原因）都按与框架日志相同的
/// 格式输出——JSON 模式走 stdout 的 JSON，文本模式走 stderr 文本，target 固定 "panic"。
pub fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let reason = match info.payload().downcast_ref::<&str>() {
            Some(s) => (*s).to_string(),
            None => match info.payload().downcast_ref::<String>() {
                Some(s) => s.clone(),
                None => "panic（非字符串 payload）".to_string(),
            },
        };
        let reason = match info.location() {
            Some(loc) => format!("{reason} ({}:{})", loc.file(), loc.line()),
            None => reason,
        };
        // hook 内绝不能再 panic；emit 内部只做格式化与 println/eprintln，安全。
        emit(Ev::Panic { reason });
    }));
}
