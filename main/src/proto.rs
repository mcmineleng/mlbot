//! 万能 socket 协议：父进程为服务端，插件为客户端，NDJSON 帧。
//! 因为「父为服务端、子为客户端」无法用同一连接天然配对请求/响应，
//! 故所有需要回包的消息都带唯一 id，用 id 关联回包。

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// 能力位：normal 插件可声明 http/ws/event/command:xxx；
/// 适配器插件声明 adapter:<platform>。
pub const CAP_HTTP: &str = "http";
pub const CAP_WS: &str = "ws";
pub const CAP_EVENT: &str = "event";
pub const CAP_COMMAND: &str = "command"; // 配合 routes.command 使用

#[allow(dead_code)] // 预留：由 platform 生成适配器 capability
pub fn adapter_cap(platform: &str) -> String {
    format!("adapter:{}", platform)
}

/// 插件 -> 主程序：注册。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Register {
    #[serde(default = "msg_type_register")]
    pub r#type: String,
    /// 插件 ID（三处必须严格一致：plugins.toml / manifest / 此处）
    pub id: String,
    /// 能力位数组，如 ["http","ws","event","command:texttest"] 或 ["adapter:qq"]
    pub capabilities: Vec<String>,
    /// 路由声明：http/ws 接管路径；command 声明要接管的指令名（不含前缀）
    #[serde(default)]
    pub routes: Routes,
    /// 仅 adapter：桥接的平台名，如 qq
    #[serde(default)]
    pub platform: Option<String>,
}

fn msg_type_register() -> String {
    "register".to_string()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Routes {
    /// 精确匹配的 HTTP 路径：仅命中该路径本身，不接管子路径。
    #[serde(default)]
    pub http: Vec<String>,
    /// 后缀模式（前缀匹配，贪婪）：命中该路径及其所有子路径（如声明 /1 则 /1、/1/2、/1/2/3 均归属本插件）。
    /// 注册时**覆盖**已有子路由：若先有插件用普通模式注册了 /1/2，随后本插件以后缀模式注册 /1，
    /// 则 /1/2 也改由本插件处理（旧的子路径归属被顶掉）。
    #[serde(default)]
    pub http_prefix: Vec<String>,
    /// 根路由模式（前缀匹配，兜底）：命中该路径及其子路径，但**不覆盖**已有路由，注册时把自己置于最底层。
    /// 与后缀模式的区别：后缀模式注册即抢占子树；根路由只接管「没有任何更具体路由命中」的请求。
    /// 例：已有 /1/2 归属他插件，本插件以根路由注册 /1，则 /1/2 仍归他插件，仅 /1 及其余未被认领的 /1/* 归本插件。
    /// 查找优先级：精确 > 后缀模式(最长前缀) > 根路由(最长前缀)。
    #[serde(default)]
    pub http_root: Vec<String>,
    #[serde(default)]
    pub ws: Vec<String>,
    #[serde(default)]
    pub command: Vec<String>,
}

/// 主程序 -> 插件：注册结果。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterOk {
    pub r#type: String, // register_ok
    pub id: String,
    pub socket: String, // 回显 MLBOT_SOCKET
    /// 仅当插件声明了 http/ws 能力时下发：框架分配好的独占 UDS 路径
    /// （`<connect.global.socketdir>/plugins/<id>/<uuid>.sock`）。
    /// 框架**不绑定**它，只保证该路径空闲；插件需自行在此 bind HTTP/WS 服务，
    /// 绑定完成后发 `HttpReady` 通知框架，框架才会去连接并转发。
    /// 仅 UDS，不支持 TCP / unix:fd:N。
    #[serde(default)]
    pub http_sock: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
}

/// 插件 -> 主程序：插件已在 register_ok 下发的 http_sock 上完成 bind，可以开始转发。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpReady {
    #[serde(default = "msg_type_http_ready")]
    pub r#type: String, // http_ready
    /// 插件 ID（须与注册一致）
    pub id: String,
    /// 实际监听的 UDS 路径；省略则视为使用框架下发的 http_sock
    #[serde(default)]
    pub sock: Option<String>,
    /// 已就绪的能力：http / ws；省略视为 ["http","ws"]
    #[serde(default)]
    pub capabilities: Vec<String>,
}

fn msg_type_http_ready() -> String {
    "http_ready".to_string()
}

// ---- HTTP 转发（父转发给已注册 http 路由的插件） ----

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpRequest {
    pub r#type: String, // http_request
    pub id: String,     // 关联 id
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub body_b64: Option<String>,
    pub peer: String,   // 连接者 IP:port
    pub local: String,  // 本地监听地址
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpResponse {
    pub r#type: String, // http_response
    pub id: String,
    pub status: u16,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub body_b64: Option<String>,
}

// ---- WS 转发（复用 http 入口，插件注册 ws 路由后接管） ----

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsOpen {
    pub r#type: String, // ws_open
    pub id: String,     // 连接唯一 id
    pub path: String,
    pub peer: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsFrame {
    pub r#type: String, // ws_frame
    pub id: String,
    pub text: Option<String>,
    pub bin_b64: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsClose {
    pub r#type: String, // ws_close
    pub id: String,
    #[serde(default)]
    pub code: Option<u16>,
}

// ---- 事件投递与动作调用（一切皆 OneBot v11（OB11）） ----

/// 主程序 -> 插件：投递 OneBot v11 事件（payload 为原样 OB11 event JSON）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventDeliver {
    pub r#type: String, // event
    #[serde(default)]
    pub id: Option<String>,
    pub platform: String,
    pub payload: serde_json::Value,
}

/// 插件 -> 主程序：调用 OneBot v11 动作。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionCall {
    pub r#type: String, // action
    pub id: String,
    pub action: String,
    #[serde(default)]
    pub params: serde_json::Value,
    /// 目标平台；省略则广播给所有 adapter
    #[serde(default)]
    pub platform: Option<String>,
}

/// 主程序/适配器 -> 插件：动作结果。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionResponse {
    pub r#type: String, // action_response
    pub id: String,
    pub ok: bool,
    #[serde(default)]
    pub data: serde_json::Value,
}

/// 万能 socket 上流转的顶层信封；用 r#type 区分。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Envelope {
    Register(Register),
    RegisterOk(RegisterOk),
    /// 插件 -> 主：已在分配的 UDS 上 bind 完成，可开始反代
    HttpReady(HttpReady),
    HttpRequest(HttpRequest),
    HttpResponse(HttpResponse),
    WsOpen(WsOpen),
    WsFrame(WsFrame),
    WsClose(WsClose),
    Event(EventDeliver),
    Action(ActionCall),
    ActionResponse(ActionResponse),
    /// 插件 -> 主程序：一条结构化日志（载荷即 crate::log::LogEntry 的 JSON）。
    Log(crate::log::LogEntry),
}

impl Envelope {
    pub fn new_id() -> String {
        Uuid::new_v4().to_string()
    }
}
