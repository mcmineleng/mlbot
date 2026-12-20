//! 结构化日志。
//!
//! 事件在产生处被描述成 [`Ev`]（框架自带日志），或由插件经万能 socket 送来一个
//! [`LogEntry`]。两者最终都按启动模式渲染：
//! - [`Mode::Text`]：人类可读一行，写 stderr（可上色）；
//! - [`Mode::Json`]：一行 JSON `{"time","time_zone","level","source","target"[,"msg"],"data"}`，写 stdout，不上色；
//!   `time` 为 Unix 时间戳（秒.两位亚秒），`time_zone` 为本地 UTC 偏移字符串（如 `+8` / `0`）；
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

use crate::logfmt::{Formatter, Stamp, DEFAULT_PRINT};

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum Level {
    // 插件上报的 log 帧常直接沿用日志文本里的大写级别（INFO/WARN/...），
    // 反序列化时一并接受，避免整帧被判为非法丢弃；序列化仍只输出小写。
    #[serde(alias = "DEBUG", alias = "Debug", alias = "TRACE", alias = "Trace")]
    Debug = 0,
    #[serde(alias = "INFO", alias = "Info")]
    Info = 1,
    #[serde(alias = "WARN", alias = "Warn", alias = "WARNING", alias = "Warning")]
    Warn = 2,
    #[serde(alias = "ERROR", alias = "Error", alias = "FATAL", alias = "Fatal")]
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

    /// 文本日志用的大写级别（JSON 仍用小写 as_str）。
    fn as_upper(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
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
/// 文本日志模板。None 表示用内置默认格式；reload 时可热替换。
static TEXT_FORMAT: RwLock<Option<Formatter>> = RwLock::new(None);

/// 应用 log.print / log.lang 配置（启动与 SIGHUP reload 都调用）。
/// print 为空/缺失时回退到默认格式；模板畸形时字段原样保留，不会 panic。
pub fn set_print_format(print: Option<&str>, lang: Option<&str>) {
    let tpl = print.filter(|s| !s.trim().is_empty()).unwrap_or(DEFAULT_PRINT);
    let f = Formatter::parse(tpl, lang);
    if let Ok(mut g) = TEXT_FORMAT.write() {
        *g = Some(f);
    }
}

/// 取当前文本格式化器；未配置时用默认格式现场构造（开销可忽略）。
fn text_formatter() -> Formatter {
    if let Ok(g) = TEXT_FORMAT.read() {
        if let Some(f) = g.as_ref() {
            return f.clone();
        }
    }
    Formatter::parse(DEFAULT_PRINT, Some("zh"))
}

/// 框架日志的 source 固定值。插件不允许使用这个名字。
pub const FRAMEWORK_SOURCE: &str = "mlbot";

/// 一行结构化日志（也是万能 socket 上 `log` 帧的载荷）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    /// Unix 时间戳（秒.两位亚秒），如 `1733985642.35`。
    /// 插件上报的 log 帧**不带**此字段：由框架按当前时刻强制生成，插件传什么都忽略。
    /// 这里的默认空串只用于反序列化兼容老帧。
    #[serde(default)]
    pub time: String,
    /// 本地时区相对 UTC 的整数小时偏移字符串，如 `+8` / `0` / `-1` / `+5`。
    /// 同 time：插件上报帧不带，由框架用本地时区强制补齐。
    #[serde(default)]
    pub time_zone: String,
    pub level: Level,
    /// 日志来源。插件上报的 log 帧**不带**此字段：框架按连接注册的插件 id 强制填充，
    /// 反序列化缺省空串后由 emit_plugin 覆盖。插件无法伪造 source。
    #[serde(default)]
    pub source: String,
    pub target: String,
    /// 插件自行给出的 target 可读文本。框架不知道插件 target 该怎么渲染成人类可读形式，
    /// 所以由插件在发事件时一并带上；文本模式优先用它，缺省回退到 `target`。
    /// 框架日志不带该字段（框架自己有 target 显示）。
    /// 支持 `${key}` 占位替换（按插件命名空间查 i18n，见 `i18n::expand`）。
    /// `target_text` 是旧字段名，仅作反序列化别名保留。
    #[serde(default, alias = "target_text", skip_serializing_if = "Option::is_none")]
    pub target_msg: Option<String>,
    /// 人类可读文本。框架日志 JSON 不输出（框架自行渲染）；插件日志必须带。
    /// 支持 `${key}` 占位替换，可在运行时动态拼串，如 `"${qq.code_text}: 123456789"`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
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
    Boot {
        mlbot_socket: String,
        plugins_dir: String,
    },
    UniversalListenFailed {
        uri: String,
        reason: String,
    },
    HttpListen {
        uri: String,
    },
    HttpListenFailed {
        uri: String,
        reason: String,
    },
    HttpClose {
        uri: String,
    },
    AdapterStartFailed {
        kind: String,
        uri: String,
        reason: String,
    },
    /// [[connect.adapter]] 缺少 id，已跳过该适配器（不 bind/connect 其 uri）。
    AdapterMissingId {
        index: usize,
        uri: String,
    },
    ShutdownSignal,
    Reload {
        reason: String,
    },
    ReloadFailed {
        reason: String,
    },
    // ---- server ----
    UniversalListen {
        uri: String,
    },
    UniversalClose {
        uri: String,
    },
    PluginConnEnd {
        reason: String,
    },
    // ---- ob11 ----
    ReverseListen {
        uri: String,
    },
    ReverseListenFd {
        fd: i32,
        uri: String,
    },
    ForwardConnect {
        uri: String,
    },
    ForwardConnectFd {
        fd: i32,
        uri: String,
    },
    AdapterConnected {
        connected: String,
        mode: String,
        temp_address: String,
    },
    AdapterConnectedUds {
        uri: String,
    },
    AdapterAuthFailed {
        peer: String,
        reason: String,
    },
    AdapterAuthFailedUds {
        reason: String,
    },
    AdapterHandshakeOk {
        peer: String,
    },
    AdapterHandshakeOkUds,
    AdapterConnEnd {
        reason: String,
    },
    AdapterHandshakeFailed {
        peer: String,
        reason: String,
    },
    ForwardConnEnd {
        reason: String,
    },
    ReconnectLater {
        uri: String,
    },
    AdapterClosed {
        code: u16,
        uri: String,
    },
    WsReadError {
        reason: String,
    },
    NonJsonFrame {
        text: String,
    },
    ActionRespNoEcho {
        text: String,
    },
    MetaEvent {
        met: String,
        sub: String,
    },
    NonMsgEvent {
        post: String,
    },
    UnrecognizedFrame {
        text: String,
    },
    // ---- plugin ----
    PluginStartFailed {
        id: String,
        reason: String,
    },
    PluginStarted {
        id: String,
        dir: String,
    },
    #[allow(dead_code)] // 预留：插件启动无 PID 事件
    PluginStartNoPid,
    #[allow(dead_code)] // 预留：插件重启事件（随 restart_one 接线）
    PluginRestartDone {
        id: String,
        pid: u32,
    },
    #[allow(dead_code)] // 预留：插件重启事件（随 restart_one 接线）
    PluginRestartNoPid {
        id: String,
    },
    #[allow(dead_code)] // 预留：插件重启事件（随 restart_one 接线）
    PluginRestartCmdFailed {
        id: String,
        reason: String,
    },
    // ---- bus / codec / config / http ----
    PluginRegistered {
        id: String,
        capabilities: Vec<String>,
    },
    PluginUnregistered {
        id: String,
    },
    NoAdapterDrop {
        action: String,
    },
    BadFrame {
        reason: String,
        line: String,
    },
    ReadConnEnd {
        reason: String,
    },
    SerializeFailed {
        reason: String,
    },
    EnvUnset {
        name: String,
    },
    PluginsFileMissing {
        path: String,
    },
    WsUpgrade {
        path: String,
        owner: String,
    },
    HttpConnError {
        local: String,
        reason: String,
    },
    PluginHttpReady {
        id: String,
        sock: String,
        ws: bool,
    },
    PluginHttpNotReady {
        id: String,
    },
    WsProxyFailed {
        path: String,
        reason: String,
    },
    // ---- install ----
    PluginInstallExtracted {
        zip: String,
        tmp: String,
    },
    PluginInstallScript {
        id: String,
        script: String,
    },
    PluginInstallDone {
        id: String,
        dir: String,
    },
    #[allow(dead_code)] // 预留：插件安装失败事件
    PluginInstallFailed {
        reason: String,
    },
    Panic {
        reason: String,
    },
    Fatal {
        reason: String,
    },
}

impl Ev {
    pub fn level(&self) -> Level {
        use Ev::*;
        match self {
            Boot { .. }
            | UniversalListen { .. }
            | ReverseListen { .. }
            | ReverseListenFd { .. }
            | ForwardConnect { .. }
            | ForwardConnectFd { .. }
            | AdapterConnected { .. }
            | AdapterConnectedUds { .. }
            | AdapterHandshakeOk { .. }
            | AdapterHandshakeOkUds
            | ReconnectLater { .. }
            | ShutdownSignal
            | Reload { .. }
            | UniversalClose { .. }
            | HttpClose { .. }
            | PluginStarted { .. }
            | PluginRestartDone { .. }
            | PluginRegistered { .. }
            | PluginUnregistered { .. }
            | ReadConnEnd { .. }
            | WsUpgrade { .. }
            | HttpListen { .. }
            | PluginInstallExtracted { .. }
            | PluginInstallScript { .. }
            | PluginInstallDone { .. } => Level::Info,
            NonJsonFrame { .. }
            | ActionRespNoEcho { .. }
            | MetaEvent { .. }
            | NonMsgEvent { .. }
            | UnrecognizedFrame { .. }
            | PluginConnEnd { .. } => Level::Debug,
            AdapterMissingId { .. } => Level::Warn,
            Fatal { .. } => Level::Error,
            _ => Level::Warn,
        }
    }

    /// 自由文本 target（不再是 mod::sub 形式）。
    pub fn target(&self) -> &'static str {
        use Ev::*;
        match self {
            Boot { .. } | ShutdownSignal | Reload { .. } | ReloadFailed { .. } => "boot",
            UniversalListen { .. } | UniversalListenFailed { .. } | UniversalClose { .. } => {
                "socket"
            }
            HttpListen { .. }
            | HttpListenFailed { .. }
            | HttpClose { .. }
            | WsUpgrade { .. }
            | HttpConnError { .. } => "http",
            AdapterStartFailed { .. }
            | AdapterMissingId { .. }
            | ReverseListen { .. }
            | ReverseListenFd { .. }
            | ForwardConnect { .. }
            | ForwardConnectFd { .. }
            | AdapterConnected { .. }
            | AdapterConnectedUds { .. }
            | AdapterAuthFailed { .. }
            | AdapterAuthFailedUds { .. }
            | AdapterHandshakeOk { .. }
            | AdapterHandshakeOkUds
            | AdapterConnEnd { .. }
            | AdapterHandshakeFailed { .. }
            | ForwardConnEnd { .. }
            | ReconnectLater { .. }
            | AdapterClosed { .. }
            | WsReadError { .. }
            | NonJsonFrame { .. }
            | ActionRespNoEcho { .. }
            | MetaEvent { .. }
            | NonMsgEvent { .. }
            | UnrecognizedFrame { .. } => "adapter",
            PluginStartFailed { .. }
            | PluginStarted { .. }
            | PluginStartNoPid
            | PluginRestartDone { .. }
            | PluginRestartNoPid { .. }
            | PluginRestartCmdFailed { .. }
            | PluginInstallExtracted { .. }
            | PluginInstallScript { .. }
            | PluginInstallDone { .. }
            | PluginInstallFailed { .. } => "plugin",
            PluginRegistered { .. } | PluginUnregistered { .. } | NoAdapterDrop { .. } => "bus",
            BadFrame { .. } | ReadConnEnd { .. } | SerializeFailed { .. } => "codec",
            EnvUnset { .. } | PluginsFileMissing { .. } => "config",
            PluginConnEnd { .. } => "socket",
            PluginHttpReady { .. } | PluginHttpNotReady { .. } | WsProxyFailed { .. } => "http",
            Panic { .. } | Fatal { .. } => "panic",
        }
    }

    /// 文本模式的中文 target 回退值（JSON 仍用 ASCII 的 `target()`）。
    /// 语言文件缺失或该 key 未翻译时才用它，避免把语言写死在代码里。
    pub fn target_zh(&self) -> &'static str {
        use Ev::*;
        match self {
            Boot { .. } | ShutdownSignal | Reload { .. } | ReloadFailed { .. } => "启动",
            UniversalListen { .. }
            | UniversalListenFailed { .. }
            | UniversalClose { .. }
            | PluginConnEnd { .. } => "框架通信Socket",
            HttpListen { .. }
            | HttpListenFailed { .. }
            | HttpClose { .. }
            | WsUpgrade { .. }
            | HttpConnError { .. } => "http",
            AdapterStartFailed { .. }
            | AdapterMissingId { .. }
            | ReverseListen { .. }
            | ReverseListenFd { .. }
            | ForwardConnect { .. }
            | ForwardConnectFd { .. }
            | AdapterConnected { .. }
            | AdapterConnectedUds { .. }
            | AdapterAuthFailed { .. }
            | AdapterAuthFailedUds { .. }
            | AdapterHandshakeOk { .. }
            | AdapterHandshakeOkUds
            | AdapterConnEnd { .. }
            | AdapterHandshakeFailed { .. }
            | ForwardConnEnd { .. }
            | ReconnectLater { .. }
            | AdapterClosed { .. }
            | WsReadError { .. }
            | NonJsonFrame { .. }
            | ActionRespNoEcho { .. }
            | MetaEvent { .. }
            | NonMsgEvent { .. }
            | UnrecognizedFrame { .. } => "适配器",
            PluginStartFailed { .. }
            | PluginStarted { .. }
            | PluginStartNoPid
            | PluginRestartDone { .. }
            | PluginRestartNoPid { .. }
            | PluginRestartCmdFailed { .. }
            | PluginInstallExtracted { .. }
            | PluginInstallScript { .. }
            | PluginInstallDone { .. }
            | PluginInstallFailed { .. } => "插件",
            PluginRegistered { .. } | PluginUnregistered { .. } | NoAdapterDrop { .. } => "总线",
            BadFrame { .. } | ReadConnEnd { .. } | SerializeFailed { .. } => "编解码",
            EnvUnset { .. } | PluginsFileMissing { .. } => "配置",
            PluginHttpReady { .. } | PluginHttpNotReady { .. } | WsProxyFailed { .. } => "http",
            Panic { .. } | Fatal { .. } => "异常",
        }
    }

    /// 文本模式实际显示的 target：先查 i18n 的 `mlbot.target.<ascii target>`，
    /// 缺失（含 en_US 兜底也缺）时回退到内置中文，保证启动期没语言文件也能看日志。
    pub fn target_display(&self) -> String {
        let key = format!("{}target.{}", crate::i18n::FRAMEWORK_DOMAIN, self.target());
        crate::i18n::lookup_global(&key)
            .unwrap_or_else(|| self.target_zh().to_string())
    }

    /// 事件在语言包里的名字：`mlbot.log.msg.<id>`。
    /// 新增 Ev 变体时必须在这里补一项（match 是穷尽的，漏了编译不过）。
    fn msg_id(&self) -> &'static str {
        use Ev::*;
        match self {
            Boot { .. } => "boot",
            UniversalListenFailed { .. } => "universal_listen_failed",
            HttpListen { .. } => "http_listen",
            HttpListenFailed { .. } => "http_listen_failed",
            HttpClose { .. } => "http_close",
            AdapterStartFailed { .. } => "adapter_start_failed",
            AdapterMissingId { .. } => "adapter_missing_id",
            ShutdownSignal => "shutdown_signal",
            Reload { .. } => "reload",
            ReloadFailed { .. } => "reload_failed",
            UniversalListen { .. } => "universal_listen",
            UniversalClose { .. } => "universal_close",
            PluginConnEnd { .. } => "plugin_conn_end",
            ReverseListen { .. } => "reverse_listen",
            ReverseListenFd { .. } => "reverse_listen_fd",
            ForwardConnect { .. } => "forward_connect",
            ForwardConnectFd { .. } => "forward_connect_fd",
            AdapterConnected { .. } => "adapter_connected",
            AdapterConnectedUds { .. } => "adapter_connected_uds",
            AdapterAuthFailed { .. } => "adapter_auth_failed",
            AdapterAuthFailedUds { .. } => "adapter_auth_failed_uds",
            AdapterHandshakeOk { .. } => "adapter_handshake_ok",
            AdapterHandshakeOkUds => "adapter_handshake_ok_uds",
            AdapterConnEnd { .. } => "adapter_conn_end",
            AdapterHandshakeFailed { .. } => "adapter_handshake_failed",
            ForwardConnEnd { .. } => "forward_conn_end",
            ReconnectLater { .. } => "reconnect_later",
            AdapterClosed { .. } => "adapter_closed",
            WsReadError { .. } => "ws_read_error",
            NonJsonFrame { .. } => "non_json_frame",
            ActionRespNoEcho { .. } => "action_resp_no_echo",
            MetaEvent { .. } => "meta_event",
            NonMsgEvent { .. } => "non_msg_event",
            UnrecognizedFrame { .. } => "unrecognized_frame",
            PluginStartFailed { .. } => "plugin_start_failed",
            PluginStarted { .. } => "plugin_started",
            PluginStartNoPid => "plugin_start_no_pid",
            PluginRestartDone { .. } => "plugin_restart_done",
            PluginRestartNoPid { .. } => "plugin_restart_no_pid",
            PluginRestartCmdFailed { .. } => "plugin_restart_cmd_failed",
            PluginRegistered { .. } => "plugin_registered",
            PluginUnregistered { .. } => "plugin_unregistered",
            NoAdapterDrop { .. } => "no_adapter_drop",
            BadFrame { .. } => "bad_frame",
            ReadConnEnd { .. } => "read_conn_end",
            SerializeFailed { .. } => "serialize_failed",
            EnvUnset { .. } => "env_unset",
            PluginsFileMissing { .. } => "plugins_file_missing",
            WsUpgrade { .. } => "ws_upgrade",
            HttpConnError { .. } => "http_conn_error",
            PluginHttpReady { .. } => "plugin_http_ready",
            PluginHttpNotReady { .. } => "plugin_http_not_ready",
            WsProxyFailed { .. } => "ws_proxy_failed",
            PluginInstallExtracted { .. } => "plugin_install_extracted",
            PluginInstallScript { .. } => "plugin_install_script",
            PluginInstallDone { .. } => "plugin_install_done",
            PluginInstallFailed { .. } => "plugin_install_failed",
            Panic { .. } => "panic",
            Fatal { .. } => "fatal",
        }
    }

    /// 人类可读文本（仅 Text 模式用；JSON 不输出 msg）。
    /// 优先用当前语言的 `mlbot.log.msg.<事件名>` 模板，按事件字段做 `{field}` 占位替换；
    /// 该 key 缺失（例如语言包还没部署）时回退到内置中文。
    pub fn text(&self) -> String {
        let key = format!("{}log.msg.{}", crate::i18n::FRAMEWORK_DOMAIN, self.msg_id());
        if let Some(tpl) = crate::i18n::lookup_global(&key) {
            return render_template(&tpl, &self.data());
        }
        self.text_zh()
    }

    /// 内置中文文本：语言包缺失时的兜底，避免启动早期（i18n 尚未初始化）没日志可看。
    fn text_zh(&self) -> String {
        use Ev::*;
        match self {
            Boot { mlbot_socket, plugins_dir } =>
                format!("框架启动；MLBOT_SOCKET={mlbot_socket}  插件目录={plugins_dir}"),
            UniversalListenFailed { uri, reason } => format!("框架通信 Socket {uri} 监听失败: {reason}"),
            HttpListen { uri } => format!("HTTP 监听: {uri}"),
            HttpListenFailed { uri, reason } => format!("HTTP {uri} 监听失败: {reason}"),
            AdapterStartFailed { kind, uri, reason } => format!("适配器 {kind} {uri} 失败: {reason}"),
            AdapterMissingId { index, uri } =>
                format!("[[connect.adapter]] 第 {index} 条缺少 id，已跳过该适配器（不连接/监听 {uri}）"),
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
            Boot {
                mlbot_socket,
                plugins_dir,
            } => put! { mlbot_socket = mlbot_socket.clone(), plugins_dir = plugins_dir.clone() },
            UniversalListenFailed { uri, reason } => {
                put! { uri = uri.clone(), reason = reason.clone() }
            }
            HttpListen { uri } => put! { uri = uri.clone() },
            HttpListenFailed { uri, reason } => put! { uri = uri.clone(), reason = reason.clone() },
            AdapterStartFailed { kind, uri, reason } => {
                put! { kind = kind.clone(), uri = uri.clone(), reason = reason.clone() }
            }
            AdapterMissingId { index, uri } => put! { index = *index, uri = uri.clone() },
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
            AdapterConnected {
                connected,
                mode,
                temp_address,
            } => {
                put! { connected = connected.clone(), mode = mode.clone(), temp_address = temp_address.clone() }
            }
            AdapterConnectedUds { uri } => put! { uri = uri.clone() },
            AdapterAuthFailed { peer, reason } => {
                put! { peer = peer.clone(), reason = reason.clone() }
            }
            AdapterAuthFailedUds { reason } => put! { reason = reason.clone() },
            AdapterHandshakeOk { peer } => put! { peer = peer.clone() },
            AdapterHandshakeOkUds => {}
            AdapterConnEnd { reason } => put! { reason = reason.clone() },
            AdapterHandshakeFailed { peer, reason } => {
                put! { peer = peer.clone(), reason = reason.clone() }
            }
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
            PluginRestartCmdFailed { id, reason } => {
                put! { id = id.clone(), reason = reason.clone() }
            }
            PluginRegistered { id, capabilities } => {
                put! { id = id.clone() };
                m.insert(
                    "capabilities".into(),
                    Value::Array(capabilities.iter().cloned().map(Value::String).collect()),
                );
            }
            PluginUnregistered { id } => put! { id = id.clone() },
            NoAdapterDrop { action } => put! { action = action.clone() },
            BadFrame { reason, line } => put! { reason = reason.clone(), line = line.clone() },
            ReadConnEnd { reason } | SerializeFailed { reason } => put! { reason = reason.clone() },
            EnvUnset { name } => put! { name = name.clone() },
            PluginsFileMissing { path } => put! { path = path.clone() },
            WsUpgrade { path, owner } => put! { path = path.clone(), owner = owner.clone() },
            HttpConnError { local, reason } => {
                put! { local = local.clone(), reason = reason.clone() }
            }
            Panic { reason } | Fatal { reason } => put! { reason = reason.clone() },
            PluginHttpReady { id, sock, ws } => {
                put! { id = id.clone(), sock = sock.clone(), ws = *ws }
            }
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

/// 把语言包里的消息模板按事件字段渲染成一行文本。
/// 占位符写成 `{field}`，取 `Ev::data()` 里的同名字段；不认识的占位符原样保留，
/// 便于发现语言包里的拼写错误，也不会因为少字段吞掉内容。
fn render_template(tpl: &str, data: &Map<String, Value>) -> String {
    if !tpl.contains('{') {
        return tpl.to_string();
    }
    let mut out = String::with_capacity(tpl.len());
    let mut rest = tpl;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let after = &rest[start + 1..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[start..]);
            return out;
        };
        let name = &after[..end];
        match data.get(name) {
            Some(v) => out.push_str(&value_text(v)),
            None => {
                out.push('{');
                out.push_str(name);
                out.push('}');
            }
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

/// JSON 值转日志文本：字符串去引号，数组/数字沿用 JSON 形式（`["http"]` / `42`）。
fn value_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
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

/// 组装一条落地日志对象（--json 同款：time/time_zone/level/source/target[/target_msg]/msg/data）。
/// 框架事件没有 msg，这里用其文本渲染补上，保证接口返回的每条都带 msg。
fn entry_obj(
    time: String,
    time_zone: String,
    lvl: Level,
    source: &str,
    target: &str,
    target_msg: Option<&str>,
    msg: Option<&str>,
    data: Map<String, Value>,
) -> Value {
    let mut m = Map::new();
    m.insert("time".into(), Value::String(time));
    m.insert("time_zone".into(), Value::String(time_zone));
    m.insert("level".into(), Value::String(lvl.as_str().into()));
    m.insert("source".into(), Value::String(source.into()));
    m.insert("target".into(), Value::String(target.into()));
    if let Some(tt) = target_msg {
        if !tt.is_empty() {
            m.insert("target_msg".into(), Value::String(tt.into()));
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

    // 过滤：since / until。time 已统一为 Unix 时间戳（秒.两位亚秒），按数值比较。
    // 入参兼容 RFC3339（time_key 会解析成秒）；实在解析不了才回退字典序。
    if let Some(since) = f.since.as_deref() {
        if let Some(k) = time_key(since) {
            items.retain(|v| {
                v.get("time")
                    .and_then(|t| t.as_str())
                    .and_then(time_key)
                    .map(|t| t >= k)
                    .unwrap_or(false)
            });
        } else {
            items.retain(|v| {
                v.get("time")
                    .and_then(|t| t.as_str())
                    .map(|t| t >= since)
                    .unwrap_or(false)
            });
        }
    }
    if let Some(until) = f.until.as_deref() {
        if let Some(k) = time_key(until) {
            items.retain(|v| {
                v.get("time")
                    .and_then(|t| t.as_str())
                    .and_then(time_key)
                    .map(|t| t <= k)
                    .unwrap_or(false)
            });
        } else {
            items.retain(|v| {
                v.get("time")
                    .and_then(|t| t.as_str())
                    .map(|t| t <= until)
                    .unwrap_or(false)
            });
        }
    }
    if let Some(min) = f.min_level.as_deref() {
        items.retain(|v| {
            v.get("level")
                .and_then(|l| l.as_str())
                .map(|l| level_ge(l, min))
                .unwrap_or(false)
        });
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

/// 本地时区相对 UTC 的偏移字符串。整点偏移输出 `+8` / `0` / `-1`；
/// 非整点（如印度 +05:30）输出 `+5:30`。偏移取系统本地时区（含 DST），
/// Windows 走 Win32 API、Linux/macOS/BSD 走 localtime_r。全程不 panic。
fn tz_string(offset_secs: i32) -> String {
    if offset_secs == 0 {
        return "0".to_string();
    }
    let sign = if offset_secs < 0 { '-' } else { '+' };
    let abs = offset_secs.unsigned_abs();
    let hours = abs / 3600;
    let mins = (abs % 3600) / 60;
    if mins == 0 {
        format!("{sign}{hours}")
    } else {
        format!("{sign}{hours}:{mins:02}")
    }
}

/// 把 `tz_string` 的输出解析回 UTC 偏移秒数；空串或畸形返回 None。
#[allow(dead_code)] // 保留：将来若恢复解析插件自带时间，供 from_unix 使用
fn parse_tz(s: &str) -> Option<i32> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    if s == "0" || s == "+0" || s == "-0" {
        return Some(0);
    }
    let (neg, body) = match *s.as_bytes().first()? {
        b'+' => (false, &s[1..]),
        b'-' => (true, &s[1..]),
        _ => (false, s),
    };
    let (h, m) = match body.split_once(':') {
        Some((h, m)) => (h.parse::<i32>().ok()?, m.parse::<i32>().ok()?),
        None => (body.parse::<i32>().ok()?, 0),
    };
    let total = h.checked_mul(3600)? + m.checked_mul(60)?;
    Some(if neg { -total } else { total })
}

/// 一次日志的时间快照：WS/--json 用的 Unix 时间戳（秒.两位亚秒）、
/// 时区字符串，以及文本模板 `log.print` 渲染用的日历字段。一次采样，处处一致。
struct TimeParts {
    unix: String,
    zone: String,
    stamp: Stamp,
}

impl TimeParts {
    /// 用当前本地时刻构造。
    fn now() -> Self {
        let l = chrono::offset::Local::now();
        Self::from_datetime(&l)
    }

    /// 从任意时区的时间点构造（Local 或 FixedOffset 均可）。
    fn from_datetime<Tz: chrono::TimeZone>(dt: &chrono::DateTime<Tz>) -> Self {
        use chrono::{Datelike, Offset, Timelike};
        let secs = dt.timestamp();
        let centis = dt.timestamp_subsec_millis() / 10; // 两位亚秒（厘秒）
        let offset_secs = dt.offset().fix().local_minus_utc();
        Self {
            unix: format!("{secs}.{centis:02}"),
            zone: tz_string(offset_secs),
            stamp: Stamp {
                year: dt.year(),
                month: dt.month(),
                day: dt.day(),
                hour: dt.hour(),
                minute: dt.minute(),
                second: dt.second(),
                nanos: dt.timestamp_subsec_nanos(),
            },
        }
    }

    /// 插件若已按新格式发来 Unix 时间戳，则原样保留其时刻与 zone；
    /// zone 为空或非法时用框架本地时区解释。失败返回 None。
    #[allow(dead_code)] // 保留：插件上报时间改由框架强制生成后暂未使用
    fn from_unix(s: &str, zone: &str) -> Option<Self> {
        use chrono::{Offset, TimeZone};
        let total: f64 = s.trim().parse().ok()?;
        if !total.is_finite() || total < 0.0 {
            return None;
        }
        let mut secs = total.floor() as i64;
        let mut centis = ((total - secs as f64) * 100.0).round() as u32;
        // 舍入可能得到 100 厘秒（如 0.999），进位到下一秒，避免出现 `...s.100`。
        if centis >= 100 {
            secs += 1;
            centis -= 100;
        }
        let off = parse_tz(zone).unwrap_or_else(|| {
            chrono::offset::Local::now().offset().fix().local_minus_utc()
        });
        let dt = chrono::FixedOffset::east_opt(off)?
            .timestamp_opt(secs, (centis * 10_000_000).min(999_999_999))
            .single()?;
        Some(Self::from_datetime(&dt))
    }

    /// 兼容插件老帧的 ISO/RFC3339 时间戳，解析出时刻与其时区偏移。
    #[allow(dead_code)] // 保留：插件上报时间改由框架强制生成后暂未使用
    fn from_iso(s: &str) -> Option<Self> {
        let dt = chrono::DateTime::parse_from_rfc3339(s).ok()?;
        Some(Self::from_datetime(&dt))
    }
}

/// 把日志时间转成可比较的秒数（Unix 时间戳优先，兼容 RFC3339 以便平滑过渡）。
fn time_key(s: &str) -> Option<f64> {
    if let Ok(v) = s.trim().parse::<f64>() {
        if v.is_finite() {
            return Some(v);
        }
    }
    chrono::DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|d| d.timestamp() as f64 + d.timestamp_subsec_millis() as f64 / 1000.0)
}

/// 模板 `${level}` 的显示文本：由 i18n 的 `mlbot.log.level.<等级>` 控制
/// （如 zh_CN 的 "信息"、en_US 的 "Info"）。语言包缺失或该 key 未翻译时
/// 回退到大写英文级别，保证启动期还没加载语言文件时日志照样可读。
fn level_display(lvl: Level) -> String {
    let key = format!("{}log.level.{}", crate::i18n::FRAMEWORK_DOMAIN, lvl.as_str());
    crate::i18n::lookup_global(&key)
        .unwrap_or_else(|| lvl.as_upper().to_string())
}

/// 文本行渲染（stderr）——这是**第 2 次文本替换**：
/// 传入的 source/target/msg 都已是展开后的最终文本，这里只负责把 log.print 模板里的
/// `${source}` / `${target}` / `${msg}` / `${level}` 等占位符替换掉（渲染成一行）。
/// `${level}` 的取值单独由 [`level_display`] 走 i18n 决定。
fn print_text(stamp: &Stamp, lvl: Level, source: &str, target: &str, msg: &str) {
    let fmt = text_formatter();
    let level = level_display(lvl);
    let line = fmt.render(stamp, &level, source, target, msg);
    if USE_COLOR.load(Ordering::Relaxed) {
        // 颜色只作用在级别文本上：找到渲染出来的级别串的位置包 ANSI，
        // 避免破坏用户自定义模板，也不会因 i18n 后级别不再是 INFO 而漏上色。
        let c = color_level(lvl);
        if !c.is_empty() {
            if let Some(i) = line.find(level.as_str()) {
                let mut colored = String::with_capacity(line.len() + c.len() + C_RESET.len());
                colored.push_str(&line[..i]);
                colored.push_str(c);
                colored.push_str(&level);
                colored.push_str(C_RESET);
                colored.push_str(&line[i + level.len()..]);
                eprintln!("{colored}");
                return;
            }
        }
    }
    eprintln!("{line}");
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
    let tp = TimeParts::now();
    let text = ev.text();
    let data = ev.data();
    if mode == Mode::Text as u8 || mode == Mode::Both as u8 {
        // 第 1 次文本替换：框架 target 由 i18n 的 mlbot.target.* 决定显示文本；
        // 第 2 次文本替换在 print_text 里，把结果代入模板的 ${target}/${msg}。
        print_text(
            &tp.stamp,
            lvl,
            FRAMEWORK_SOURCE,
            &ev.target_display(),
            &text,
        );
    }
    let json_mode = mode == Mode::Json as u8 || mode == Mode::Both as u8;
    if json_mode {
        let entry = LogEntry {
            time: tp.unix.clone(),
            time_zone: tp.zone.clone(),
            level: lvl,
            source: FRAMEWORK_SOURCE.into(),
            target: ev.target().into(),
            target_msg: None,
            msg: None,
            data: data.clone(),
        };
        print_json(&entry);
    }
    // 无论何种模式都留历史：统一 Unix 时间戳 + 时区，补 msg（框架文本渲染）后入环。
    let obj = entry_obj(
        tp.unix,
        tp.zone,
        lvl,
        FRAMEWORK_SOURCE,
        ev.target(),
        None,
        Some(&text),
        data,
    );
    ring_push(obj);
}

/// 渲染一条来自插件的日志（经万能 socket 收到）。
/// 插件可带 level/target + msg + target_msg，两个文本字段都支持 `${key}` 占位替换。
/// source 取连接注册的插件 id、time/time_zone 取框架当前时刻——一律由框架决定，
/// 插件帧里若带了这几个字段也会被无条件覆盖，无法伪造 source=mlbot。
pub fn emit_plugin(mut entry: LogEntry, plugin_id: &str) {
    let mode = MODE.load(Ordering::Relaxed);
    if (entry.level as u8) < MAX_LEVEL.load(Ordering::Relaxed) {
        return;
    }
    // 【第 1 次文本替换】插件上报的文本字段先做 i18n 展开：
    // `${key}` 按插件命名空间 `plugin.<id>.<key>` 解析，`${global:xxx}` 直取完整 key
    // （例如 `${global:punct.comma}` 拿框架标点）。当前语言缺 key 惰性回退 en_US，
    // 仍缺则原样保留 `${key}`。例如 target_msg = "${test.text}" -> "测试文本"。
    // 展开必须在 JSON 落地与模板渲染之前完成，最终输出只看解析后的文本，
    // 绝不能把 "${test.text}" 原样丢给 logfmt 当成模板字段解析。
    if let Some(tm) = entry.target_msg.take() {
        entry.target_msg = Some(crate::i18n::expand(plugin_id, &tm));
    }
    if let Some(m) = entry.msg.take() {
        entry.msg = Some(crate::i18n::expand(plugin_id, &m));
    }
    // 框架侧强制注入：来源 = 连接身份，时刻/时区 = 当前本地时刻。
    entry.source = plugin_id.to_string();
    let tp = TimeParts::now();
    entry.time = tp.unix.clone();
    entry.time_zone = tp.zone.clone();
    if mode == Mode::Text as u8 || mode == Mode::Both as u8 {
        let msg = entry.msg.clone().unwrap_or_default();
        let target_disp = entry.target_msg.as_deref().unwrap_or(&entry.target);
        // 【第 2 次文本替换】把上面展开好的 target/msg 代入 log.print 模板的
        // ${target} / ${msg}；${level} 由 mlbot.log.level.* 控制（见 level_display）。
        print_text(&tp.stamp, entry.level, &entry.source, target_disp, &msg);
    }
    if mode == Mode::Json as u8 || mode == Mode::Both as u8 {
        print_json(&entry);
    }
    // 入环（占位符已展开成最终文本）
    let obj = entry_obj(
        tp.unix,
        tp.zone,
        entry.level,
        &entry.source,
        &entry.target,
        entry.target_msg.as_deref(),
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
