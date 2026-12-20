//! 万能 socket 协议：父进程为服务端，插件为客户端，NDJSON 帧。
//! 因为「父为服务端、子为客户端」无法用同一连接天然配对请求/响应，
//! 故所有需要回包的消息都带唯一 id，用 id 关联回包。

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// 一条指令注册声明：既兼容旧的纯字符串（普通模式），也支持关联对象声明模式。
/// TOML/JSON 形态：
///   "foo"                              -> 普通模式（已有别的插件占用则注册失败）
///   { command = "bar", mode = "force" } -> 强制模式（覆盖占用者，回包带 warn）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CommandEntry {
    Plain(String),
    Detailed {
        #[serde(alias = "name")]
        command: String,
        #[serde(default = "default_command_mode")]
        mode: String,
    },
}

fn default_command_mode() -> String {
    "normal".to_string()
}

impl CommandEntry {
    pub fn name(&self) -> &str {
        match self {
            CommandEntry::Plain(s) => s,
            CommandEntry::Detailed { command, .. } => command,
        }
    }

    /// force = 强制覆盖；其余（含缺省 normal）视为普通模式。
    pub fn is_force(&self) -> bool {
        matches!(self, CommandEntry::Detailed { mode, .. } if mode.eq_ignore_ascii_case("force"))
    }
}

/// 注册结果中的单条指令注册状态，供插件精确知道每条指令的注册结果。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandRegResult {
    pub command: String,
    /// ok | conflict | overridden
    pub status: String,
    /// conflict/overridden 时给出占用或原持有者的插件 id
    #[serde(default)]
    pub by: Option<String>,
    /// 该条是否强制模式
    #[serde(default)]
    pub force: bool,
}

fn msg_type_command_register() -> String {
    "command_register".to_string()
}
fn msg_type_command_register_resp() -> String {
    "command_register_resp".to_string()
}
fn msg_type_command_list() -> String {
    "command_list".to_string()
}
fn msg_type_command_list_resp() -> String {
    "command_list_resp".to_string()
}

/// 插件 -> 主程序：运行时动态注册/注销指令。注册数组元素可为字符串或带 mode 的对象。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandRegister {
    #[serde(default = "msg_type_command_register")]
    pub r#type: String,
    pub id: String,
    /// 要注册的指令；元素形态见 CommandEntry（默认 normal）
    #[serde(default)]
    pub commands: Vec<CommandEntry>,
    /// 要注销的指令名（不含前缀）；仅注销本插件持有的
    #[serde(default)]
    pub unregister: Vec<String>,
}

/// 主程序 -> 插件：动态注册结果。逐条状态在 results，warn 汇总覆盖提示。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandRegisterResp {
    #[serde(default = "msg_type_command_register_resp")]
    pub r#type: String,
    pub id: String,
    pub ok: bool,
    #[serde(default)]
    pub results: Vec<CommandRegResult>,
    /// 强制覆盖时汇总："指令 xxx 原由插件 yyy 注册，已被覆盖"
    #[serde(default)]
    pub warn: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
}

/// 插件/ctl -> 主程序：查询所有指令及注册插件。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandList {
    #[serde(default = "msg_type_command_list")]
    pub r#type: String,
    pub id: String,
    /// 可选：只查某个插件注册的指令
    #[serde(default)]
    pub plugin_id: Option<String>,
}

/// 主程序 -> 查询方：command_list 回包。data = { commands: [{ command, plugin }] }。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandListResp {
    #[serde(default = "msg_type_command_list_resp")]
    pub r#type: String,
    pub id: String,
    pub ok: bool,
    #[serde(default)]
    pub data: serde_json::Value,
}

/// 能力位：normal 插件可声明 http/ws/event/command:xxx；
/// 适配器插件声明 adapter:<platform>。
pub const CAP_HTTP: &str = "http";
pub const CAP_WS: &str = "ws";
#[allow(dead_code)] // event 能力位保留：event 通道不再下发通知，此常量仅供协议约定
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
    /// 指令声明：兼容纯字符串（普通模式）与带 mode 的关联对象（强制模式）
    #[serde(default)]
    pub command: Vec<CommandEntry>,
}

/// 主程序 -> 插件：注册结果。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterOk {
    #[serde(default)]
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
    /// 逐条指令注册状态（仅当插件声明了 command 能力时下发）
    #[serde(default)]
    pub command_results: Vec<CommandRegResult>,
    /// 强制注册覆盖了别的插件时汇总的警告文本
    #[serde(default)]
    pub warn: Option<String>,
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
    #[serde(default)]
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
    pub peer: String,  // 连接者 IP:port
    pub local: String, // 本地监听地址
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpResponse {
    #[serde(default)]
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
    #[serde(default)]
    pub r#type: String, // ws_open
    pub id: String,     // 连接唯一 id
    pub path: String,
    pub peer: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsFrame {
    #[serde(default)]
    pub r#type: String, // ws_frame
    pub id: String,
    pub text: Option<String>,
    pub bin_b64: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsClose {
    #[serde(default)]
    pub r#type: String, // ws_close
    pub id: String,
    #[serde(default)]
    pub code: Option<u16>,
}

// ---- 事件投递与动作调用（一切皆 OneBot v11（OB11）） ----

/// 主程序 -> 插件：投递 OneBot v11 事件（payload 为原样 OB11 event JSON）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventDeliver {
    #[serde(default)]
    pub r#type: String, // event
    #[serde(default)]
    pub id: Option<String>,
    pub platform: String,
    /// 具体适配器 id（配置 [[connect.adapter]].id），注入事件顶层 adapter_id。
    /// 省略时回退为 platform。
    #[serde(default)]
    pub adapter_id: Option<String>,
    pub payload: serde_json::Value,
}

/// 插件 -> 主程序：调用 OneBot v11 动作。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionCall {
    #[serde(default)]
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
    #[serde(default)]
    pub r#type: String, // action_response
    pub id: String,
    pub ok: bool,
    #[serde(default)]
    pub data: serde_json::Value,
}

/// 插件 -> 主程序：查询框架运行历史日志（在框架通信 socket 上直接收发）。
/// 各筛选字段均可选；不传任何筛选则返回最近 [`DEFAULT_LOG_LIMIT`] 条。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LogQuery {
    #[serde(default)]
    pub r#type: String, // log_query
    pub id: String,     // 关联 id，回包原样带回
    /// 取最近 N 条（与 earliest / range 互斥，优先级：range > earliest > latest）
    #[serde(default)]
    pub latest: Option<usize>,
    /// 取最远（最早）N 条
    #[serde(default)]
    pub earliest: Option<usize>,
    /// 按时间排序后的下标区间 [from, to]（含端点，0 基；to 省略则到末尾）
    #[serde(default)]
    pub from: Option<usize>,
    #[serde(default)]
    pub to: Option<usize>,
    /// 时间范围（RFC3339，与日志 time 同格式；since 含、until 含）
    #[serde(default)]
    pub since: Option<String>,
    #[serde(default)]
    pub until: Option<String>,
    /// 最低级别过滤：debug/info/warn/error（含该级别及以上）
    #[serde(default)]
    pub min_level: Option<String>,
    /// 精确来源过滤（框架为 mlbot，插件为其 id）
    #[serde(default)]
    pub source: Option<String>,
    /// target 精确过滤
    #[serde(default)]
    pub target: Option<String>,
    /// 排序：true 为时间正序（旧→新），默认 false 为倒序（新→旧）
    #[serde(default)]
    pub asc: bool,
}

pub const DEFAULT_LOG_LIMIT: usize = 50;

/// 主程序 -> 插件：日志查询回包。`data.logs` 为日志条目数组（--json 同款结构，含 msg/target）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogQueryResp {
    #[serde(default)]
    pub r#type: String, // log_query_resp
    pub id: String,
    pub ok: bool,
    #[serde(default)]
    pub data: serde_json::Value,
}

/// 控制端（mlbotctl）-> 主程序：请求安装插件包。
/// zip 为控制端可见的本地路径；框架在该路径上执行 install::run。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallReq {
    #[serde(default = "msg_type_install")]
    pub r#type: String, // install
    pub id: String,     // 关联 id，回包原样带回
    /// 插件 zip 包路径（框架进程可见）
    pub zip: String,
    /// 可选安装目标目录；省略则用配置的 plugins_dir/<id>
    #[serde(default)]
    pub into: Option<String>,
}

fn msg_type_install() -> String {
    "install".to_string()
}

fn msg_type_install_resp() -> String {
    "install_resp".to_string()
}

/// 主程序 -> 控制端：安装结果。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallResp {
    #[serde(default = "msg_type_install_resp")]
    pub r#type: String, // install_resp
    pub id: String,
    pub ok: bool,
    /// 成功时的安装目录
    #[serde(default)]
    pub dir: Option<String>,
    /// 失败原因
    #[serde(default)]
    pub error: Option<String>,
}

// ---- 流式安装（真 WS：控制走文本帧，归档走二进制帧） ----
//
// 二进制帧 payload = 16 字节裸 UUID（begin 时由框架下发） + 归档字节。
// 一个 WS binary message 对应一次安装；UUID 只出现在 message 开头。

/// 控制端 -> 框架：声明一次流式安装会话。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallBegin {
    #[serde(default = "msg_type_install_begin")]
    pub r#type: String, // install_begin
    pub id: String,     // 关联 id，回包原样带回
    /// 编码：本轮支持 tar / tar.gz / zip（字符串，含点；白名单校验在服务端）
    pub encoding: String,
    /// 二进制帧封装格式：seq（默认，分片）或 raw（单帧不分片）。
    /// seq: 每个 binary message = [16B UUID][4B seq BE][1B flags][chunk]，flags bit0=FIN。
    /// raw: 每个 binary message = [16B UUID][整个归档]（兼容旧行为，只允许一帧）。
    #[serde(default = "default_framing")]
    pub framing: String,
    /// 压缩后字节数（可选，声明超过上限直接拒绝）
    #[serde(default)]
    pub compressed_size: Option<u64>,
    /// 解压后总字节数声明（可选；服务端仍独立限额校验）
    #[serde(default)]
    pub uncompressed_size: Option<u64>,
    /// 归档字节 sha256（hex，可选；结束时比对）
    #[serde(default)]
    pub sha256: Option<String>,
    /// 目标插件版本（可选，仅记录）
    #[serde(default)]
    pub version: Option<String>,
    /// 可选安装目标目录；省略用 plugins_dir/<id>
    #[serde(default)]
    pub into: Option<String>,
}

fn msg_type_install_begin() -> String {
    "install_begin".to_string()
}

fn default_framing() -> String {
    "seq".to_string()
}

/// 框架 -> 控制端：begin 结果。成功时 session 为 32 位小写 hex（16 字节裸 UUID）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallBeginResp {
    #[serde(default = "msg_type_install_begin_resp")]
    pub r#type: String, // install_begin_resp
    pub id: String,
    pub ok: bool,
    #[serde(default)]
    pub session: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
}

fn msg_type_install_begin_resp() -> String {
    "install_begin_resp".to_string()
}

/// 控制端 -> 框架：归档已发完，提交安装。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallEnd {
    #[serde(default = "msg_type_install_end")]
    pub r#type: String, // install_end
    pub id: String,
    /// 16 字节裸 UUID 的 hex（与二进制帧头一致）
    pub session: String,
    /// 可选覆盖 sha256（对归档原始字节）
    #[serde(default)]
    pub sha256: Option<String>,
}

fn msg_type_install_end() -> String {
    "install_end".to_string()
}

/// 控制端 -> 框架：主动中止会话。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallAbort {
    #[serde(default = "msg_type_install_abort")]
    pub r#type: String, // install_abort
    pub session: String,
    #[serde(default)]
    pub reason: Option<String>,
}

fn msg_type_install_abort() -> String {
    "install_abort".to_string()
}

/// 框架 -> 控制端：安装进度（文本帧）。phase = unpack | run_script | move_files。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallProgress {
    #[serde(default = "msg_type_install_progress")]
    pub r#type: String, // install_progress
    pub id: String,
    pub session: String,
    pub phase: String,
    /// 整体百分比 0..=100
    pub percent: u8,
}

fn msg_type_install_progress() -> String {
    "install_progress".to_string()
}

/// 框架 -> 控制端：安装过程错误（会话随即失效）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallError {
    #[serde(default = "msg_type_install_error")]
    pub r#type: String, // install_error
    pub id: String,
    pub session: String,
    /// 错误码：bad_session / bad_encoding / too_large / bad_path / bad_gzip /
    /// bad_tar / bad_zip / sha_mismatch / timeout / io / internal
    pub code: String,
    pub msg: String,
}

fn msg_type_install_error() -> String {
    "install_error".to_string()
}

/// 控制端 -> 框架：插件管理操作（enable/disable/start/stop/restart/reload/remove）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginCtl {
    #[serde(default = "msg_type_plugin_ctl")]
    pub r#type: String, // plugin_ctl
    pub id: String,
    /// enable | disable | start | stop | restart | reload | remove
    pub op: String,
    pub plugin_id: String,
}

fn msg_type_plugin_ctl() -> String {
    "plugin_ctl".to_string()
}

/// 框架 -> 控制端：插件管理结果。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginCtlResp {
    #[serde(default = "msg_type_plugin_ctl_resp")]
    pub r#type: String, // plugin_ctl_resp
    pub id: String,
    pub ok: bool,
    #[serde(default)]
    pub error: Option<String>,
}

fn msg_type_plugin_ctl_resp() -> String {
    "plugin_ctl_resp".to_string()
}

/// 控制端 -> 框架：框架自身生命周期操作。ctl 只发信号，框架自行完成。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CtlCmd {
    #[serde(default = "msg_type_ctl_cmd")]
    pub r#type: String, // ctl_cmd
    pub id: String,
    /// stop | restart | reload
    pub op: String,
}

fn msg_type_ctl_cmd() -> String {
    "ctl_cmd".to_string()
}

/// 框架 -> 控制端：生命周期操作已受理。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CtlResp {
    #[serde(default = "msg_type_ctl_resp")]
    pub r#type: String, // ctl_resp
    pub id: String,
    pub ok: bool,
    #[serde(default)]
    pub error: Option<String>,
}

fn msg_type_ctl_resp() -> String {
    "ctl_resp".to_string()
}

/// 配置 / KV / RAMKV / 数据目录 统一请求体。
///
/// 读取类（config_get / kv_get / ramkv_get）：`path` 声明要取的路径，
/// 字符串 `"connect.event"` 或数组 `["connect","event"]` 均可；省略取整份。
/// 回包 `data` 是等效 JSON（TOML 表 -> JSON 对象，TOML 数组 -> JSON 数组）。
///
/// 编辑类（config_edit / kv_edit / ramkv_edit）：`edit` / `add` / `remove`
/// 三选一（同时给则按 remove -> add -> edit 顺序执行），内容是嵌套 JSON，
/// 逐层对应配置文件/存储里的表与键：
///   * `edit`   覆盖写入；数组整体替换（要追加请先读再写，或用 add）。
///   * `add`    数组追加元素；关联表插入新键，**已存在则失败**（不覆盖）。
///   * `remove` 数组按值删全部匹配项，整数数组按「第 n 项」(1-based) 删；
///              传 `null` 表示砍掉该键（连带其下所有内容）。
///   * `edit` 里的 `null` 是**真的写入空值**（KV/RAMKV 的 JSON null）；
///     TOML 无 null 类型，config_edit 里传 null 会报错，请用 remove 删键。
///
/// `plugin_id`：kv/ramkv/data_dir 的目标插件，省略即自己（按连接注册 id 隔离）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageReq {
    #[serde(default)]
    pub r#type: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remove: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_id: Option<String>,
}

/// 上述请求统一回包：读取结果放 `data`，data_dir 的路径放 `path`，失败放 `error`。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageResp {
    #[serde(default)]
    pub r#type: String,
    pub id: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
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
    /// 插件 -> 主程序：运行时动态注册/注销指令
    CommandRegister(CommandRegister),
    /// 主程序 -> 插件：动态注册回包
    CommandRegisterResp(CommandRegisterResp),
    /// 插件/ctl -> 主程序：查询指令列表
    CommandList(CommandList),
    /// 主程序 -> 查询方：指令列表回包
    CommandListResp(CommandListResp),
    /// 插件 -> 主程序：查询历史日志
    LogQuery(LogQuery),
    /// 主程序 -> 插件：日志查询回包
    LogQueryResp(LogQueryResp),
    /// 插件 -> 主程序：一条结构化日志。level/target 必带，msg / target_msg 支持
    /// `${key}` 占位替换（按插件命名空间查 i18n，可带 `global:` 前缀）。
    /// source/time/time_zone 由框架按连接身份与当前时刻强制填充，不要上报。
    Log(crate::log::LogEntry),
    /// 控制端 -> 主程序：安装插件包（旧：传本地路径，保留兼容）
    Install(InstallReq),
    /// 主程序 -> 控制端：安装结果（旧路径安装 + 新流式安装最终回包共用）
    InstallResp(InstallResp),
    /// 流式安装：声明会话（文本帧）
    InstallBegin(InstallBegin),
    InstallBeginResp(InstallBeginResp),
    InstallEnd(InstallEnd),
    InstallAbort(InstallAbort),
    InstallProgress(InstallProgress),
    InstallError(InstallError),
    /// 插件管理控制
    PluginCtl(PluginCtl),
    PluginCtlResp(PluginCtlResp),
    /// 框架自身生命周期控制
    CtlCmd(CtlCmd),
    CtlResp(CtlResp),
    /// 读取 config.toml 指定路径（等效 JSON）
    ConfigGet(StorageReq),
    ConfigGetResp(StorageResp),
    /// 用 toml_edit 就地改 config.toml，保留注释/顺序/原有结构
    ConfigEdit(StorageReq),
    ConfigEditResp(StorageResp),
    /// 读取 <配置目录>/data/kv_storage/<id>.kv（JSON 纯文本）
    KvGet(StorageReq),
    KvGetResp(StorageResp),
    /// 编辑上述 KV 文件
    KvEdit(StorageReq),
    KvEditResp(StorageResp),
    /// 读取内存 RAMKV（不落盘、按插件隔离）
    RamkvGet(StorageReq),
    RamkvGetResp(StorageResp),
    /// 编辑内存 RAMKV
    RamkvEdit(StorageReq),
    RamkvEditResp(StorageResp),
    /// 取插件数据目录（MLBOT_PLUGIN_DATA），可带 plugin_id 取别的插件的
    DataDir(StorageReq),
    DataDirResp(StorageResp),
}

impl Envelope {
    pub fn new_id() -> String {
        Uuid::new_v4().to_string()
    }
}
