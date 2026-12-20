//! Wasm 插件 ABI 的类型定义与序列化契约。
//!
//! 设计要点（与前期讨论对齐）：
//! - UMO 作为会话主键：`platform:message_type:session_id`，本版 platform 仅 onebotv11。
//! - 收发组件**大小写不同**：接收(事件)用大写 `Plain/At/Image...`；发送(send)用小写 `plain/at/image...`。
//! - 事件信封 `{type, data}`；message 存储信封 `{type: "receive"|"send", data}`。
//! - 所有跨边界结构用 serde_json 序列化为字符串传递（Wasm 线性内存里就是 UTF-8 JSON）。
//!   二进制附件另走 ptr+len（见 host.rs 的 message_send 大对象优化，实验期先统一 JSON）。

use serde::{Deserialize, Serialize};

/// 会话主键：platform:message_type:session_id
/// 例：onebotv11:GroupMessage:99887766 / onebotv11:FriendMessage:10086
pub type Umo = String;

pub const PLATFORM_ONEBOTV11: &str = "onebotv11";

/// 组装 UMO（插件不应自己拼，宿主在事件里给；此函数供宿主侧使用）
pub fn make_umo(platform: &str, msg_type: &str, session_id: &str) -> Umo {
    format!("{platform}:{msg_type}:{session_id}")
}

/// 解析 UMO，返回 (platform, message_type, session_id)
pub fn parse_umo(umo: &str) -> Option<(String, String, String)> {
    let parts: Vec<&str> = umo.splitn(3, ':').collect();
    if parts.len() == 3 {
        Some((parts[0].to_string(), parts[1].to_string(), parts[2].to_string()))
    } else {
        None
    }
}

// ==================== 接收方向：组件大写（AstrBotMessage） ====================

/// 事件里的消息链组件（接收：大写 type）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum InComponent {
    Plain { text: String },
    At { qq: String, #[serde(default)] name: Option<String> },
    AtAll,
    Image { #[serde(default)] file: Option<String>, #[serde(default)] url: Option<String>,
            #[serde(default)] width: Option<u32>, #[serde(default)] height: Option<u32> },
    Record { #[serde(default)] file: Option<String>, #[serde(default)] url: Option<String> },
    Video { #[serde(default)] url: Option<String> },
    File { #[serde(default)] file: Option<String>, #[serde(default)] name: Option<String> },
    Reply { id: String },
    Face { id: String },
    /// 平台独有段，透传（onebotv11 的 Node/Nodes/Poke/Json 等）
    #[serde(other)]
    Unknown,
}

/// 消息类型（大写，对齐 AstrBot）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MsgType {
    GroupMessage,
    FriendMessage,
    OtherMessage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sender {
    pub user_id: String,
    #[serde(default)] pub nickname: Option<String>,
    #[serde(default)] pub card: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupInfo {
    pub group_id: String,
    #[serde(default)] pub group_name: Option<String>,
    #[serde(default)] pub owner: Option<String>,
    #[serde(default)] pub admins: Option<Vec<String>>,
    #[serde(default)] pub member_count: Option<u32>,
}

/// 接收：完整 AstrBotMessage（plugin_event_message 的 data）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InMessage {
    #[serde(rename = "type")] pub msg_type: MsgType,
    pub umo: Umo,
    #[serde(default)] pub message_str: Option<String>,
    #[serde(default)] pub message_id: Option<String>,
    #[serde(default)] pub timestamp: Option<i64>,
    pub sender: Sender,
    #[serde(default)] pub group: Option<GroupInfo>,
    pub message: Vec<InComponent>,
    #[serde(default)] pub raw_message: Option<String>,
}

/// 接收：指令事件（plugin_event_command 的 data）——message 换成 command(argv 二维数组)，不带 prefix。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InCommand {
    #[serde(rename = "type")] pub msg_type: MsgType,
    pub umo: Umo,
    #[serde(default)] pub message_str: Option<String>,
    #[serde(default)] pub message_id: Option<String>,
    #[serde(default)] pub timestamp: Option<i64>,
    pub sender: Sender,
    #[serde(default)] pub group: Option<GroupInfo>,
    /// argv：每个元素是一个 argv 段（段内是组件数组）。argv0=指令名（首文本段按空格切）。
    pub command: Vec<Vec<InComponent>>,
    #[serde(default)] pub raw_message: Option<String>,
}

// ==================== 发送方向：组件小写（message_send 入参） ====================

/// 发送的组件（小写 type）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum OutComponent {
    Plain { text: String },
    At { qq: String },
    AtAll,
    Reply { message_id: String },
    Image { #[serde(default)] url: Option<String>, #[serde(default)] file: Option<String> },
    Record { #[serde(default)] file: Option<String>, #[serde(default)] url: Option<String> },
    Video { #[serde(default)] url: Option<String> },
    File { #[serde(default)] file: Option<String>, #[serde(default)] name: Option<String> },
    Face { id: String },
}

/// 发送：host_message_send 入参 {umo, message}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutMessage {
    pub umo: Umo,
    pub message: Vec<OutComponent>,
}

// ==================== 事件信封（宿主→插件投递） ====================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum PluginEvent {
    #[serde(rename = "message")]
    Message(InMessage),
    #[serde(rename = "command")]
    Command(InCommand),
    #[serde(rename = "log")]
    Log(LogEntry),
    // bus 是任意表，单独走 plugin_bus，不进这个枚举
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub level: String,
    /// framework | plugin:<id> | all
    pub target: String,
    #[serde(default)] pub plugin_id: Option<String>,
    #[serde(default)] pub timestamp: Option<i64>,
    pub message: String,
    /// log_ex 传入的 vars（get_batch_text 同款 global+per_key）。落盘原样保留，
    /// message 里的 ${var:xxx} 占位符不展开，展示时才展开。
    #[serde(default)] pub vars: Option<serde_json::Value>,
}

// ==================== 存储信封（message 落盘：receive/send） ====================

/// message 存储的每行信封：{type:"receive"|"send", data}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum MsgStoreRecord {
    #[serde(rename = "receive")]
    Receive(InMessage),
    #[serde(rename = "send")]
    Send(SendRecord),
}

/// send 落盘记录：在 OutMessage 基础上补 timestamp + message_id，便于时间线与引用对齐。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendRecord {
    pub umo: Umo,
    pub message: Vec<OutComponent>,
    #[serde(default)] pub message_id: Option<String>,
    #[serde(default)] pub timestamp: Option<i64>,
}

// ==================== 插件→宿主：register 声明 ====================

/// host_register 入参：声明式订阅，不传插件 id。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RegisterDecl {
    #[serde(default)] pub commands: Vec<String>,
    #[serde(default)] pub listen_message: bool,
    #[serde(default)] pub listen_log: Option<LogListen>,
    /// HTTP 路由声明（覆盖/模糊/强制语义）
    #[serde(default)] pub http_routes: Vec<RouteDecl>,
    #[serde(default)] pub ws_routes: Vec<RouteDecl>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogListen {
    /// framework | all | plugin
    pub scope: String,
    #[serde(default)] pub plugin_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteDecl {
    pub path: String,
    /// exact | prefix | root
    pub kind: String,
    /// normal（占用则失败）| force（覆盖）
    #[serde(default)] pub mode: String,
}

/// register 冲突结果（对齐原 CommandRegResult）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegResult {
    pub ok: bool,
    #[serde(default)] pub conflict: Option<String>,
    #[serde(default)] pub overridden: bool,
    #[serde(default)] pub by: Option<String>,
}

// ==================== 查询条件（log / message 同款匹配） ====================

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct QueryCond {
    #[serde(default)] pub umo: Option<Umo>,
    #[serde(default)] pub sender: Option<String>,
    #[serde(default)] pub keyword: Option<String>,
    #[serde(default)] pub regex: Option<String>,
    #[serde(default)] pub level: Option<String>,
    #[serde(default)] pub target: Option<String>,
    /// message 专用：receive | send | all
    #[serde(default)] pub direction: Option<String>,
    #[serde(default)] pub time_from: Option<i64>,
    #[serde(default)] pub time_to: Option<i64>,
    #[serde(default)] pub limit: Option<usize>,
    #[serde(default)] pub before: Option<String>,
}
