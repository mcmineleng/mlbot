//! 配置解析：config.toml / plugins.toml / manifest.toml。
//! 关键点：所有 *.uri 支持「单值字符串」或「字符串数组」两种形态；
//! 数组时绑定多个位置，MLBOT_SOCKET 取第一个。

use crate::log;
use std::path::{Path, PathBuf};

use serde::Deserialize;

/// 一个监听/连接端点，由 uri 字符串解析而来。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    /// tcp://host:port ，可带应用层路径（如 OneBot WS 的 /onebot/v11/ws）
    Tcp {
        host: String,
        port: u16,
        path: Option<String>,
    },
    /// Unix: 路径形式。
    /// Unix 平台为 /abs/path；Windows 平台为具名 UDS 路径，
    /// 允许 unix:C:/xxx 或 unix:C:\xxx（反斜杠也会归一化为 /）。
    Unix { path: String },
    /// unix:fd:N —— 从继承的 fd N 建立。**仅 Unix**，Windows 编译期剥除。
    #[cfg(unix)]
    Fd { fd: i32 },
}

/// 带协议的端点（http/ws 复用 Endpoint 描述底层传输）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemeEndpoint {
    pub scheme: Scheme,
    pub ep: Endpoint,
}

/// 适配器身份：反向 WS（我们是服务端，适配器连入）还是正向 WS（我们是 OB 客户端，主动连）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdapterRole {
    /// type = "server"：反向 WS，我们监听，适配器主动连入。同一入口可被多个适配器连接。
    Server,
    /// type = "client"：正向 WS，我们作为 OneBot 客户端主动连到适配器。
    Client,
}

impl AdapterRole {
    fn parse(s: &str) -> anyhow::Result<Self> {
        match s {
            "server" => Ok(AdapterRole::Server),
            "client" => Ok(AdapterRole::Client),
            _ => anyhow::bail!(
                "connect.adapter.type 仅支持 \"server\"/\"client\"，got: {}",
                s
            ),
        }
    }
}

/// 一条 [[connect.adapter]] 规格。uri_full 保留原始写法用于日志（含应用层协议头）。
#[derive(Debug, Clone)]
pub struct AdapterSpec {
    pub role: AdapterRole,
    pub uri_full: String,
    pub ep: SchemeEndpoint,
    /// OB11 鉴权 token。server(反向)：校验对端 Authorization；client(正向)：握手自带。
    pub token: Option<String>,
    /// 适配器 id（必填）：注入到入站事件顶层的 adapter_id，供插件区分事件来自哪个适配器。
    /// 配置 [[connect.adapter]].id 缺失/空白时，该条适配器在解析阶段被跳过并产生 warn。
    pub id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    Http,
    Ws,
    Raw,
}

impl SchemeEndpoint {
    /// 该方法给插件用的 MLBOT_SOCKET 表述：
    /// tcp -> tcp://host:port ; unix -> unix:/path ; fd -> unix:fd:N
    pub fn as_socket_str(&self) -> String {
        match &self.ep {
            Endpoint::Tcp { host, port, .. } => format!("tcp://{}:{}", host, port),
            Endpoint::Unix { path } => format!("unix:{}", path),
            #[cfg(unix)]
            Endpoint::Fd { fd } => format!("unix:fd:{}", fd),
        }
    }

    /// 注入给插件的 MLBOT_SOCKET 表述：显式带 ws:// 应用层协议头，
    /// 表明这是真 WebSocket 端点（插件端需按 WS 握手）。
    ///   tcp -> ws://host:port ; unix -> ws://unix:/path ; fd -> ws://unix:fd:N
    /// 与 as_socket_str() 的区别：后者用于 http uri / 内部 map key，保持传输层原样。
    pub fn as_mlbot_socket_str(&self) -> String {
        match &self.ep {
            Endpoint::Tcp { host, port, .. } => format!("ws://{}:{}", host, port),
            Endpoint::Unix { path } => format!("ws://unix:{}", path),
            #[cfg(unix)]
            Endpoint::Fd { fd } => format!("ws://unix:fd:{}", fd),
        }
    }
}

/// 解析单个 uri。支持：
///   http://host:port  |  http://unix:/path  |  http://unix:fd:N
///   ws://...          （同上）
///   tcp://host:port
///   unix:/abs | unix:./rel | unix:rel | unix:///abs | unix:fd:N
/// `base` 为配置目录（MLBOT_CONFIG），用于把 unix 相对路径归一化为绝对路径——
/// 插件子进程会 chdir 到自身目录，若传相对路径会指错位置。
pub fn parse_uri(s: &str, base: &Path) -> anyhow::Result<SchemeEndpoint> {
    // (scheme, rest, 是否显式声明了 unix 传输)
    let (scheme, rest, forced_unix) = if let Some(r) = s.strip_prefix("http://") {
        (Scheme::Http, r, false)
    } else if let Some(r) = s.strip_prefix("ws://") {
        (Scheme::Ws, r, false)
    } else if let Some(r) = s.strip_prefix("tcp://") {
        (Scheme::Raw, r, false)
    } else if let Some(r) = s.strip_prefix("unix://") {
        // unix:///abs/path
        (Scheme::Raw, r, true)
    } else if let Some(r) = s.strip_prefix("unix:") {
        (Scheme::Raw, r, true)
    } else {
        anyhow::bail!("无法识别的 uri 协议: {}", s);
    };

    // http/ws 内部允许再套一层 unix:
    let ep = if scheme == Scheme::Http || scheme == Scheme::Ws {
        if let Some(p) = rest.strip_prefix("unix:") {
            parse_unix_or_fd(p, base)?
        } else {
            parse_tcp(rest)?
        }
    } else if forced_unix {
        // 显式 unix: 前缀：rest 一律当作 socket 路径（fd: 例外），不再尝试按 tcp 解析。
        parse_unix_or_fd(rest, base)?
    } else {
        parse_raw_rest(rest, base)?
    };

    Ok(SchemeEndpoint { scheme, ep })
}

/// 适配器专用 URI 解析：**必须**显式带应用层协议头（ws:// 或 http://），
/// 即 `ws://host:port` / `ws://unix:/path` / `ws://unix:fd:N`。
/// 裸写 `unix:/xxx`、`tcp://host:port` 一律拒绝——适配器必须显式声明应用层协议。
pub fn parse_adapter_uri(s: &str, base: &Path) -> anyhow::Result<SchemeEndpoint> {
    let trimmed = s.trim();
    if !(trimmed.starts_with("ws://") || trimmed.starts_with("http://")) {
        anyhow::bail!(
            "connect.adapter.uri 必须显式带应用层协议头（ws:// 或 http://），如 ws://127.0.0.1:3001 或 ws://unix:/tmp/x.sock；不允许裸写: {}",
            s
        );
    }
    parse_uri(trimmed, base)
}

/// raw 端点剩余串解析（无显式协议前缀时）：fd: 仅 Unix；绝对/盘符/相对路径 -> Unix；其余 -> tcp。
fn parse_raw_rest(rest: &str, base: &Path) -> anyhow::Result<Endpoint> {
    #[cfg(unix)]
    if let Some(fd) = rest.strip_prefix("fd:") {
        return Ok(Endpoint::Fd { fd: fd.parse()? });
    }
    if is_unix_path(rest) || is_relative_path(rest) {
        return Ok(Endpoint::Unix {
            path: normalize_unix_path(rest, base),
        });
    }
    parse_tcp(rest)
}

/// 是否为相对路径形式（./ x/ ../ 或纯文件名），用于无显式协议时的启发式判定。
fn is_relative_path(s: &str) -> bool {
    s.starts_with("./")
        || s.starts_with("../")
        || s == "."
        || s == ".."
        || (!s.contains(':') && !s.contains('\\') && s.ends_with(".sock"))
}

/// 判定是否为 UDS 路径而非 host:port：以 / 开头、Windows 盘符、或含反斜杠。
fn is_unix_path(s: &str) -> bool {
    if s.starts_with('/') {
        return true;
    }
    let b = s.as_bytes();
    if b.len() >= 3 && b[1] == b':' && (b[2] == b'/' || b[2] == b'\\') {
        return true;
    }
    s.contains('\\')
}

/// 归一化 UDS 路径：反斜杠统一成 /。
fn normalize_path(s: &str) -> String {
    s.replace('\\', "/")
}

fn parse_tcp(rest: &str) -> anyhow::Result<Endpoint> {
    // 允许尾随应用层路径：host:port/path... （如 ws://127.0.0.1:6700/onebot/v11/ws）
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], Some(rest[i..].to_string())),
        None => (rest, None),
    };
    let (host, port) = authority
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("tcp 地址缺少端口: {}", rest))?;
    Ok(Endpoint::Tcp {
        host: host.to_string(),
        port: port.parse()?,
        path,
    })
}

fn parse_unix_or_fd(rest: &str, base: &Path) -> anyhow::Result<Endpoint> {
    #[cfg(unix)]
    if let Some(fd) = rest.strip_prefix("fd:") {
        return Ok(Endpoint::Fd { fd: fd.parse()? });
    }
    Ok(Endpoint::Unix {
        path: normalize_unix_path(rest, base),
    })
}

/// 归一化 UDS 路径：反斜杠统一成 /；相对路径相对 base（MLBOT_CONFIG）展开为绝对路径。
fn normalize_unix_path(s: &str, base: &Path) -> String {
    let norm = normalize_path(s);
    let p = std::path::Path::new(&norm);
    if p.is_relative() {
        base.join(p).to_string_lossy().replace('\\', "/")
    } else {
        norm
    }
}

/// 在 TOML 解析「之前」对原始文本做环境变量展开。
///
/// 语义对齐 TOML 引号规则：
///   * 双引号基本串 "unix:$HOME/123.sock"  -> 展开 $VAR / ${VAR}
///   * 单引号字面量串 'unix:$HOME/123.sock' -> 原样保留，不展开
/// 因为 toml crate 解析后两种引号都归一成同一个 String，引号信息会丢失，
/// 所以必须在解析前基于原始文本处理。对所有配置项（不限 *.uri）生效。
pub fn expand_env_in_toml(src: &str) -> String {
    expand_vars(src, &|name| std::env::var(name).ok())
}

/// 带配置变量的展开：`$CONFIG_<路径>` 取配置值，其它仍取环境变量。
/// 例：`ws://unix:${CONFIG_connect.global.socketdir}/mlbot.sock`
pub fn expand_vars_with_config(src: &str, cfg: &Config) -> String {
    expand_vars(src, &|name| {
        if let Some(path) = name.strip_prefix("CONFIG_") {
            return cfg.value_by_path(path);
        }
        std::env::var(name).ok()
    })
}

fn expand_vars(src: &str, lookup: &dyn Fn(&str) -> Option<String>) -> String {
    let bytes: Vec<char> = src.chars().collect();
    let n = bytes.len();
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < n {
        match bytes[i] {
            // 注释：整行原样拷贝
            '#' => {
                while i < n && bytes[i] != '\n' {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            // 单引号字面量串：不展开
            '\'' => {
                if i + 2 < n && bytes[i + 1] == '\'' && bytes[i + 2] == '\'' {
                    out.push_str("'''");
                    i += 3;
                    while i < n {
                        if i + 2 < n
                            && bytes[i] == '\''
                            && bytes[i + 1] == '\''
                            && bytes[i + 2] == '\''
                        {
                            out.push_str("'''");
                            i += 3;
                            break;
                        } else {
                            out.push(bytes[i]);
                            i += 1;
                        }
                    }
                } else {
                    out.push('\'');
                    i += 1;
                    while i < n && bytes[i] != '\'' {
                        out.push(bytes[i]);
                        i += 1;
                    }
                    if i < n {
                        out.push('\'');
                        i += 1;
                    }
                }
            }
            // 双引号基本串：展开 $VAR / ${VAR}，保留转义
            '"' => {
                if i + 2 < n && bytes[i + 1] == '"' && bytes[i + 2] == '"' {
                    out.push_str("\"\"\"");
                    i += 3;
                    while i < n {
                        if i + 2 < n
                            && bytes[i] == '"'
                            && bytes[i + 1] == '"'
                            && bytes[i + 2] == '"'
                        {
                            out.push_str("\"\"\"");
                            i += 3;
                            break;
                        } else if bytes[i] == '\\' {
                            if i + 1 < n {
                                out.push(bytes[i]);
                                out.push(bytes[i + 1]);
                                i += 2;
                            } else {
                                out.push(bytes[i]);
                                i += 1;
                            }
                        } else if bytes[i] == '$' {
                            i += expand_dollar(&bytes, i, &mut out, lookup);
                        } else {
                            out.push(bytes[i]);
                            i += 1;
                        }
                    }
                } else {
                    out.push('"');
                    i += 1;
                    while i < n && bytes[i] != '"' {
                        if bytes[i] == '\\' {
                            if i + 1 < n {
                                out.push(bytes[i]);
                                out.push(bytes[i + 1]);
                                i += 2;
                            } else {
                                out.push(bytes[i]);
                                i += 1;
                            }
                        } else if bytes[i] == '$' {
                            i += expand_dollar(&bytes, i, &mut out, lookup);
                        } else {
                            out.push(bytes[i]);
                            i += 1;
                        }
                    }
                    if i < n {
                        out.push('"');
                        i += 1;
                    }
                }
            }
            _ => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    out
}

/// 在 bytes[i]=='$' 处展开一个变量，返回消耗的字节数；把结果写入 out。
fn expand_dollar(
    bytes: &[char],
    i: usize,
    out: &mut String,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> usize {
    if i + 1 < bytes.len() && bytes[i + 1] == '{' {
        // ${VAR}
        let mut j = i + 2;
        let mut name = String::new();
        while j < bytes.len() && bytes[j] != '}' {
            name.push(bytes[j]);
            j += 1;
        }
        let end = if j < bytes.len() { j + 1 } else { j };
        // logfmt 模板占位符（${level} / ${target} / ${year_%4d} 等）原样保留，
        // 不当环境变量展开、不报未设置。只有不认识的变量才去 lookup（环境 / $CONFIG_）。
        if crate::logfmt::is_known_field(&name) {
            out.push_str("${");
            out.push_str(&name);
            out.push('}');
            return end - i;
        }
        match lookup(&name) {
            Some(v) => out.push_str(&v),
            None => log::emit(log::Ev::EnvUnset { name: name.clone() }),
        }
        end - i
    } else {
        // 只支持 ${...} 形式；裸写 $VAR 一律原样保留字面量，
        // 不查环境、不报未设置。后面的字符由主循环逐字处理，
        // 因此 $FOO${BAR} 会保留 $FOO、只展开 ${BAR}。
        out.push('$');
        1
    }
}

/// 一个 *.uri 配置项：单值或数组。用 untagged 枚举天然支持两种 TOML 形态。
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum UriValue {
    One(String),
    Many(Vec<String>),
}

impl UriValue {
    pub fn parse_all(&self, base: &Path) -> anyhow::Result<Vec<SchemeEndpoint>> {
        match self {
            UriValue::One(s) => Ok(vec![parse_uri(s, base)?]),
            UriValue::Many(v) => v.iter().map(|x| parse_uri(x, base)).collect(),
        }
    }
}

/// config.toml 原始结构（connect.* 为扁平 key，用二次结构接收）。
#[derive(Debug, Deserialize)]
struct RawConfig {
    connect: Option<ConnectTable>,
    plugins: Option<PluginsTable>,
    plugin: Option<PluginTable>,
    command: Option<CommandTable>,
    log: Option<LogTable>,
    i18n: Option<I18nTable>,
}

/// [i18n] 段：运行时语言包选择。对应配置目录 `i18n/<lang>.mp` 与各插件的 `i18n/<lang>.mp`。
#[derive(Debug, Deserialize)]
struct I18nTable {
    /// 语言名，如 zh_CN / en_US；缺省 zh_CN。缺 key 时回退 en_US。
    lang: Option<String>,
}

/// [log] 段：文本日志的显示格式。
#[derive(Debug, Deserialize)]
struct LogTable {
    /// 文本日志模板，形如 "${year}.${month}.${day} ... ${level} ${target} ${msg}"。
    print: Option<String>,
    /// daypart 语言：zh -> 上午/下午，en -> AM/PM。
    lang: Option<String>,
}

/// [plugin] 段：插件进程相关全局设置。
#[derive(Debug, Deserialize)]
struct PluginTable {
    /// 运行 command.start/stop/restart/reload 脚本所用的 shell。
    /// 空/未设置时默认 "/bin/env bash"（Windows 下忽略，固定用 cmd）。
    shell: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ConnectTable {
    http: Option<UriTable>,
    event: Option<UriTable>,
    adapter: Option<Vec<AdapterEntryRaw>>,
    global: Option<GlobalTable>,
}

/// [connect.global] 段：全局连接相关设置。
#[derive(Debug, Deserialize)]
struct GlobalTable {
    /// 插件 UDS 目录：注册 HTTP 路由的插件会在此拿到一个独占 sock 路径。
    socketdir: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
struct UriTable {
    uri: Option<UriValue>,
}

/// [[connect.adapter]] 单条原始项。type=server|client，uri 为完整协议地址。
#[derive(Debug, Clone, Deserialize)]
struct AdapterEntryRaw {
    r#type: Option<String>,
    uri: Option<String>,
    token: Option<String>,
    /// 适配器 id（可选），注入事件顶层 adapter_id；省略按序号回退。
    id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PluginsTable {
    dir: Option<String>,
    exit: Option<String>,
    exit_timeout_secs: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct CommandTable {
    prefix: Option<String>,
}

/// 处理后的运行配置。
#[derive(Debug)]
pub struct Config {
    pub http: Vec<SchemeEndpoint>,
    pub event: Vec<SchemeEndpoint>,
    pub adapter: Vec<AdapterSpec>,
    pub plugins_dir: PathBuf,
    pub exit_signal: String,
    pub exit_timeout_secs: u64,
    #[allow(dead_code)] // 预留：指令前缀，尚未接入派发
    pub command_prefix: String,
    /// 运行插件脚本用的 shell（Windows 下固定 cmd，忽略此值）
    pub plugin_shell: String,
    /// 传给插件的 MLBOT_SOCKET（event 第一个端点的 socket 表述）
    pub mlbot_socket: String,
    /// 插件 UDS 目录（connect.global.socketdir）：插件 HTTP/WS 服务 sock 的存放位置
    pub plugin_sock_dir: PathBuf,
    /// 文本日志模板（log.print）；None 用内置默认格式
    pub log_print: Option<String>,
    /// daypart 语言：zh / en
    pub log_lang: String,
    /// 运行时 i18n 语言名（zh_CN / en_US ...）；决定启动时加载哪一份 mp。
    pub i18n_lang: String,
    /// 解析期发现的缺 id 适配器 (序号从1, uri)，延迟到 log.print 生效后 emit。
    pub pending_adapter_warns: Vec<(usize, String)>,
    pub base_dir: PathBuf,
}

impl Default for Config {
    /// install 子命令用：配置缺失/有误时只取到可用的 plugins_dir。
    fn default() -> Self {
        let base_dir = std::env::var_os("MLBOT_BASE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let plugins_dir = base_dir.join("plugins");
        Config {
            http: Vec::new(),
            adapter: Vec::new(),
            event: Vec::new(),
            plugins_dir,
            exit_signal: "SIGTERM".into(),
            exit_timeout_secs: 5,
            command_prefix: "/".into(),
            plugin_shell: if cfg!(windows) {
                "cmd".into()
            } else {
                "sh".into()
            },
            mlbot_socket: String::new(),
            plugin_sock_dir: base_dir.join("plugins").join("run"),
            log_print: None,
            log_lang: "zh".into(),
            i18n_lang: "zh_CN".into(),
            pending_adapter_warns: Vec::new(),
            base_dir,
        }
    }
}

/// 把 toml 解析错误翻译成对用户（中文用户）友好的提示：
/// 定位到出错行/列，附上原文片段，并把 toml 的类型/语法原因翻成中文一句话。
/// 只说「这里应该是什么」，不教怎么改（修法见 README）。
fn explain_toml_err(raw: &str, path: &std::path::Path, e: &toml::de::Error) -> String {
    // toml 0.8 的 de::Error 没有 line_col()，用 span()（字节区间）换算行列
    let (ln, col, line_text) = if let Some(span) = e.span() {
        let start = span.start.min(raw.len());
        let up_to = &raw[..start];
        let ln = up_to.chars().filter(|&c| c == '\n').count() + 1;
        let col = up_to.chars().rev().take_while(|&c| c != '\n').count() + 1;
        let lt = raw
            .lines()
            .nth(ln.saturating_sub(1))
            .unwrap_or("")
            .trim()
            .to_string();
        (ln, col, lt)
    } else {
        (0, 0, String::new())
    };
    format!(
        "配置文件 {} 第 {} 行第 {} 列解析失败：\n    出错内容：{}\n    {}",
        path.display(),
        ln,
        col,
        line_text,
        translate_reason(e.message()),
    )
}

/// 把 toml 的英文原因翻成中文一句话，只说明期望类型是什么。
fn translate_reason(msg: &str) -> String {
    let m = msg.to_lowercase();
    if m.contains("expected a sequence") || m.contains("expected sequence") {
        "这里应该是数组（例如 connect.adapter 应写成 [[connect.adapter]] 的形式）。".into()
    } else if m.contains("expected a table") || m.contains("expected table") {
        "这里应该是一个表（[section] 或内联表 {...}）。".into()
    } else if m.contains("expected a string") {
        "这里应该是一个字符串（用双引号或单引号包起来）。".into()
    } else if m.contains("expected a boolean") {
        "这里应该是布尔值 true 或 false。".into()
    } else if m.contains("expected an integer")
        || m.contains("expected a float")
        || m.contains("expected a number")
    {
        "这里应该是一个数字。".into()
    } else if m.contains("duplicate key") {
        format!("重复的键：{}", msg)
    } else if m.contains("unexpected character") || m.contains("invalid") && m.contains("escape") {
        "字符串里含有非法字符或转义，请检查引号是否成对。".into()
    } else if m.contains("expected") && m.contains("found eof") {
        "配置到此意外结束，可能少了引号、括号或 = 号。".into()
    } else {
        format!("原因：{}", msg)
    }
}

impl Config {
    /// 从原始配置表构造一个只够回答 `$CONFIG_*` 查询的最小 Config（用于第二轮展开前取值）。
    fn peek_config(rc: &RawConfig, dir: &Path) -> Self {
        let plugin_sock_dir = rc
            .connect
            .as_ref()
            .and_then(|c| c.global.as_ref())
            .and_then(|g| g.socketdir.clone())
            .filter(|s| !s.is_empty())
            .map(|s| resolve_path(dir, &s))
            .unwrap_or_else(|| dir.join("plugins").join("run"));
        let plugins_dir = rc
            .plugins
            .as_ref()
            .and_then(|p| p.dir.clone())
            .filter(|s| !s.is_empty())
            .map(|s| resolve_path(dir, &s))
            .unwrap_or_else(|| dir.join("plugins"));
        Self {
            http: Vec::new(),
            event: Vec::new(),
            adapter: Vec::new(),
            plugins_dir,
            exit_signal: rc
                .plugins
                .as_ref()
                .and_then(|p| p.exit.clone())
                .unwrap_or_else(|| "SIGTERM".into()),
            exit_timeout_secs: rc
                .plugins
                .as_ref()
                .and_then(|p| p.exit_timeout_secs)
                .unwrap_or(5),
            command_prefix: rc
                .command
                .as_ref()
                .and_then(|c| c.prefix.clone())
                .unwrap_or_else(|| "/".into()),
            plugin_shell: rc
                .plugin
                .as_ref()
                .and_then(|p| p.shell.clone())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(default_shell),
            mlbot_socket: String::new(),
            plugin_sock_dir,
            log_print: rc
                .log
                .as_ref()
                .and_then(|l| l.print.clone())
                .filter(|s| !s.trim().is_empty()),
            log_lang: rc
                .log
                .as_ref()
                .and_then(|l| l.lang.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "zh".into()),
            i18n_lang: rc
                .i18n
                .as_ref()
                .and_then(|l| l.lang.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "zh_CN".into()),
            pending_adapter_warns: Vec::new(),
            base_dir: dir.to_path_buf(),
        }
    }

    /// 取配置值，供 `$CONFIG_<配置名称>` 变量展开使用。
    /// 名称写点号路径，如 `connect.global.socketdir`、`plugins.dir`。
    /// 支持的表/字段：[connect.global] socketdir；[plugins] dir/exit/exit_timeout_secs；
    /// [plugin] shell；[command] prefix；[log] print/lang；[connect.http]/[connect.event] 第一个 uri。
    pub fn value_by_path(&self, path: &str) -> Option<String> {
        let mut it = path.split('.');
        let (head, tail) = (it.next()?, it.collect::<Vec<_>>().join("."));
        match (head, tail.as_str()) {
            ("connect", "global.socketdir") => {
                Some(self.plugin_sock_dir.to_string_lossy().replace('\\', "/"))
            }
            ("connect", "http.uri") => self.http.first().map(|s| s.as_socket_str()),
            ("connect", "event.uri") => self.event.first().map(|s| s.as_socket_str()),
            ("plugins", "dir") => Some(self.plugins_dir.to_string_lossy().replace('\\', "/")),
            ("plugins", "exit") => Some(self.exit_signal.clone()),
            ("plugins", "exit_timeout_secs") => Some(self.exit_timeout_secs.to_string()),
            ("plugin", "shell") => Some(self.plugin_shell.clone()),
            ("command", "prefix") => Some(self.command_prefix.clone()),
            ("log", "print") => self.log_print.clone(),
            ("log", "lang") => Some(self.log_lang.clone()),
            ("i18n", "lang") => Some(self.i18n_lang.clone()),
            _ => None,
        }
    }

    /// 从 MLBOT_CONFIG 目录加载 config.toml。
    pub fn load() -> anyhow::Result<Self> {
        let dir = std::env::var("MLBOT_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("/etc/mlbot"));
        let path = dir.join("config.toml");
        let raw = std::fs::read_to_string(&path)
            .map_err(|e| anyhow::anyhow!("读取配置 {} 失败: {}", path.display(), e))?;
        let raw = expand_env_in_toml(&raw);
        // 第一轮解析只为拿到 [connect.global] 等基础值，用于第二轮展开 $CONFIG_<路径>
        let peek = toml::from_str::<RawConfig>(&raw)
            .map_err(|e| anyhow::anyhow!("{}", explain_toml_err(&raw, &path, &e)))?;
        let raw = expand_vars_with_config(&raw, &Self::peek_config(&peek, &dir));
        let rc: RawConfig = toml::from_str(&raw)
            .map_err(|e| anyhow::anyhow!("{}", explain_toml_err(&raw, &path, &e)))?;

        let http = rc
            .connect
            .as_ref()
            .and_then(|c| c.http.as_ref())
            .and_then(|h| h.uri.as_ref())
            .map(|u| u.parse_all(&dir))
            .transpose()?
            .unwrap_or_default();
        let event = rc
            .connect
            .as_ref()
            .and_then(|c| c.event.as_ref())
            .and_then(|h| h.uri.as_ref())
            .map(|u| u.parse_all(&dir))
            .transpose()?
            .unwrap_or_default();
        // 缺 id 的适配器先记录，待 log.print 模板生效后再 emit（见 main.rs flush）。
        // 解析阶段 emit 会用默认格式打印，与用户模板不一致。
        let mut pending_adapter_warns: Vec<(usize, String)> = Vec::new();
        let adapter = rc
            .connect
            .as_ref()
            .and_then(|c| c.adapter.as_ref())
            .map(|entries| -> anyhow::Result<Vec<AdapterSpec>> {
                let mut out = Vec::new();
                for (i, e) in entries.iter().enumerate() {
                    let role = AdapterRole::parse(e.r#type.as_deref().ok_or_else(|| {
                        anyhow::anyhow!("[[connect.adapter]] 第 {} 条缺少 type", i + 1)
                    })?)?;
                    let uri = e
                        .uri
                        .as_deref()
                        .ok_or_else(|| {
                            anyhow::anyhow!("[[connect.adapter]] 第 {} 条缺少 uri", i + 1)
                        })?
                        .to_string();
                    let ep = parse_adapter_uri(&uri, &dir)?;
                    let token = e.token.clone().filter(|s| !s.is_empty());
                    // id 为必填：缺失/空白则整条适配器跳过（不 bind/connect 其 uri）。
                    let id = match e.id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                        Some(id) => id.to_string(),
                        None => {
                            pending_adapter_warns.push((i + 1, uri.clone()));
                            continue;
                        }
                    };
                    out.push(AdapterSpec {
                        role,
                        uri_full: uri,
                        ep,
                        token,
                        id,
                    });
                }
                Ok(out)
            })
            .transpose()?
            .unwrap_or_default();

        // 框架通信 Socket 地址解析优先级：
        //   1. MLBOT_SOCKET 环境变量（最高，直接指定 sock/tcp；覆盖配置）
        //   2. connect.event.uri
        //   3. 默认：Unix -> ws://unix:/run/mlbot/mlbot.sock
        //           Windows -> ws://unix:%LOCALAPPDATA%/Temp/mlbot/mlbot.sock
        let event = if let Ok(sock) = std::env::var("MLBOT_SOCKET") {
            if !sock.trim().is_empty() {
                // MLBOT_SOCKET 可带 ws:// 前缀（ws://unix:/path | ws://host:port），
                // 也兼容裸 unix:/path | tcp://host:port（见 parse_uri）。
                vec![parse_uri(sock.trim(), &dir)?]
            } else {
                event_from_config_or_default(event, &dir)?
            }
        } else {
            event_from_config_or_default(event, &dir)?
        };

        // connect.http.uri 未配置时不报错，回退到默认（与 event 对称，仅 scheme/名字不同）：
        //   Unix    -> http://unix:/run/mlbot-http.sock
        //   Windows -> http://unix:%LOCALAPPDATA%/Temp/mlbot/mlbot-http.sock
        let http = if http.is_empty() {
            let default_uri = if cfg!(windows) {
                let base = std::env::var_os("LOCALAPPDATA")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| {
                        std::env::var_os("TEMP")
                            .map(PathBuf::from)
                            .unwrap_or_else(|| PathBuf::from("."))
                    });
                let sock = base.join("Temp").join("mlbot").join("mlbot-http.sock");
                let sock_str = sock.to_string_lossy().replace('\\', "/");
                format!("http://unix:{sock_str}")
            } else {
                "http://unix:/run/mlbot-http.sock".to_string()
            };
            vec![parse_uri(&default_uri, &dir)?]
        } else {
            http
        };

        let plugins_dir_raw = rc
            .plugins
            .as_ref()
            .and_then(|p| p.dir.clone())
            .unwrap_or_else(|| "plugins".to_string());
        let plugins_dir = resolve_path(&dir, &plugins_dir_raw);

        let exit_signal = rc
            .plugins
            .as_ref()
            .and_then(|p| p.exit.clone())
            .unwrap_or_else(|| "SIGTERM".to_string());
        let exit_timeout_secs = rc
            .plugins
            .as_ref()
            .and_then(|p| p.exit_timeout_secs)
            .unwrap_or(5);
        let command_prefix = rc
            .command
            .as_ref()
            .and_then(|c| c.prefix.clone())
            .unwrap_or_else(|| "/".to_string());

        // plugin.shell：空/未设置默认 /bin/env bash（Windows 忽略，固定 cmd）
        let plugin_shell = rc
            .plugin
            .as_ref()
            .and_then(|p| p.shell.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(default_shell);
        let plugin_shell = if cfg!(windows) {
            "cmd".to_string()
        } else {
            plugin_shell
        };

        // MLBOT_SOCKET = event 第一个端点，显式带 ws://（真 WS 端点）
        let mlbot_socket = event[0].as_mlbot_socket_str();

        // connect.global.socketdir：插件 UDS 目录，默认 <base_dir>/plugins/run
        let plugin_sock_dir = rc
            .connect
            .as_ref()
            .and_then(|c| c.global.as_ref())
            .and_then(|g| g.socketdir.clone())
            .filter(|s| !s.is_empty())
            .map(|s| resolve_path(&dir, &s))
            .unwrap_or_else(|| dir.join("plugins").join("run"));

        Ok(Self {
            http,
            event,
            adapter,
            plugins_dir,
            exit_signal,
            exit_timeout_secs,
            command_prefix,
            plugin_shell,
            mlbot_socket,
            plugin_sock_dir,
            log_print: rc
                .log
                .as_ref()
                .and_then(|l| l.print.clone())
                .filter(|s| !s.trim().is_empty()),
            log_lang: rc
                .log
                .as_ref()
                .and_then(|l| l.lang.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "zh".into()),
            i18n_lang: rc
                .i18n
                .as_ref()
                .and_then(|l| l.lang.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "zh_CN".into()),
            pending_adapter_warns,
            base_dir: dir,
        })
    }

    /// 在 log.print 模板生效后调用：把解析期暂存的适配器缺 id warn 按用户格式发出。
    pub fn flush_pending_warns(&self) {
        for (index, uri) in &self.pending_adapter_warns {
            log::emit(log::Ev::AdapterMissingId {
                index: *index,
                uri: uri.clone(),
            });
        }
    }
}

/// connect.event.uri 未配置时的回退：Unix /run/mlbot/mlbot.sock，Windows 用用户可写目录。
/// MLBOT_SOCKET 环境变量优先于本函数（见 Config::load）。
fn event_from_config_or_default(
    event: Vec<SchemeEndpoint>,
    dir: &Path,
) -> anyhow::Result<Vec<SchemeEndpoint>> {
    if !event.is_empty() {
        return Ok(event);
    }
    let default_uri = if cfg!(windows) {
        let base = std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                std::env::var_os("TEMP")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("."))
            });
        let sock = base.join("Temp").join("mlbot").join("mlbot.sock");
        let sock_str = sock.to_string_lossy().replace('\\', "/");
        format!("ws://unix:{sock_str}")
    } else {
        "ws://unix:/run/mlbot/mlbot.sock".to_string()
    };
    Ok(vec![parse_uri(&default_uri, dir)?])
}

fn default_shell() -> String {
    if cfg!(windows) {
        "cmd".to_string()
    } else {
        "/bin/env bash".to_string()
    }
}

fn resolve_path(base: &Path, p: &str) -> PathBuf {
    let pb = PathBuf::from(p);
    if pb.is_absolute() {
        pb
    } else {
        base.join(pb)
    }
}

// ---- plugins.toml ----

#[derive(Debug, Deserialize)]
struct RawPlugins {
    plugins: Option<Vec<PluginEntry>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PluginEntry {
    pub id: String,
    pub dir: Option<String>,
    /// 启用状态：省略视为启用。disables 后 start_all 跳过，但可临时 start。
    #[serde(default)]
    pub enabled: Option<bool>,
}

impl PluginEntry {
    /// 目录名：dir 省略时取 id。
    pub fn dir_name(&self) -> &str {
        self.dir.as_deref().unwrap_or(&self.id)
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }
}

/// 修改 plugins.toml 中指定插件的 enabled 字段（存在则改，不存在则报错）。
pub fn set_plugin_enabled(base_dir: &Path, plugin_id: &str, enabled: bool) -> anyhow::Result<()> {
    let path = base_dir.join("plugins.toml");
    let raw = std::fs::read_to_string(&path)
        .map_err(|e| anyhow::anyhow!("读取 {} 失败: {}", path.display(), e))?;
    let mut value: toml::Value = toml::from_str(&raw)
        .map_err(|e| anyhow::anyhow!("解析 {} 失败: {}", path.display(), e))?;
    let items = value
        .get_mut("plugins")
        .and_then(|v| v.as_array_mut())
        .ok_or_else(|| anyhow::anyhow!("plugins.toml 中没有 [[plugins]] 数组"))?;
    for item in items.iter_mut() {
        if item.get("id").and_then(|v| v.as_str()) == Some(plugin_id) {
            item["enabled"] = toml::Value::Boolean(enabled);
            std::fs::write(&path, toml::to_string_pretty(&value)?)?;
            return Ok(());
        }
    }
    anyhow::bail!("plugins.toml 中未找到插件 {plugin_id}")
}

/// 从 plugins.toml 移除指定插件条目。
pub fn remove_plugin_entry(base_dir: &Path, plugin_id: &str) -> anyhow::Result<()> {
    let path = base_dir.join("plugins.toml");
    let raw = std::fs::read_to_string(&path)
        .map_err(|e| anyhow::anyhow!("读取 {} 失败: {}", path.display(), e))?;
    let mut value: toml::Value = toml::from_str(&raw)
        .map_err(|e| anyhow::anyhow!("解析 {} 失败: {}", path.display(), e))?;
    let items = value
        .get_mut("plugins")
        .and_then(|v| v.as_array_mut())
        .ok_or_else(|| anyhow::anyhow!("plugins.toml 中没有 [[plugins]] 数组"))?;
    let before = items.len();
    items.retain(|item| item.get("id").and_then(|v| v.as_str()) != Some(plugin_id));
    if items.len() == before {
        anyhow::bail!("plugins.toml 中未找到插件 {plugin_id}");
    }
    std::fs::write(&path, toml::to_string_pretty(&value)?)?;
    Ok(())
}

pub fn load_plugins(base_dir: &Path) -> anyhow::Result<Vec<PluginEntry>> {
    let path = base_dir.join("plugins.toml");
    let raw = match std::fs::read_to_string(&path) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // 没有插件是合法状态：不报错，按空列表继续。
            log::emit(log::Ev::PluginsFileMissing {
                path: path.display().to_string(),
            });
            return Ok(Vec::new());
        }
        Err(e) => {
            return Err(anyhow::anyhow!("读取 {} 失败: {}", path.display(), e));
        }
    };
    let expanded = expand_env_in_toml(&raw);
    let rp: RawPlugins = toml::from_str(&expanded)
        .map_err(|e| anyhow::anyhow!("{}", explain_toml_err(&expanded, &path, &e)))?;
    Ok(rp.plugins.unwrap_or_default())
}

// ---- manifest.toml（各插件目录内） ----

#[derive(Debug, Clone, Deserialize)]
pub struct Manifest {
    pub info: ManifestInfo,
    pub run: Option<RunTable>,
    pub install: Option<InstallTable>,
}

/// manifest.toml 的 [install] 表：显式声明安装脚本路径。
/// 未配置的平台不执行安装脚本，即使包内存在 install.sh / install.cmd 也不探测。
#[derive(Debug, Clone, Deserialize, Default)]
#[allow(dead_code)] // sh/cmd 按平台二选一读取，另一字段在对应平台编译时不使用
pub struct InstallTable {
    /// Unix 平台安装脚本，路径相对插件内容根目录。
    pub sh: Option<String>,
    /// Windows 平台安装脚本，路径相对插件内容根目录。
    pub cmd: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)] // name/author/desc/descfile 为清单展示预留，暂仅反序列化
pub struct ManifestInfo {
    pub id: String,
    pub name: Option<String>,
    pub author: Option<String>,
    pub desc: Option<String>,
    pub descfile: Option<String>,
    /// /help <插件id> 输出的帮助文本；缺失时回退到 desc。
    #[serde(default)]
    pub help: Option<String>,
}

impl ManifestInfo {
    /// 帮助文本：优先 help，缺失/空白则回退 desc；再缺失回退 name，最后 plugin id。
    pub fn help_or_desc(&self) -> &str {
        self.help
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| self.desc.as_deref().filter(|s| !s.trim().is_empty()))
            .or_else(|| self.name.as_deref().filter(|s| !s.trim().is_empty()))
            .unwrap_or(&self.id)
    }
}

/// [run] 里的单条命令：既可写普通字符串，也可按平台分流。
/// 注意：sh/cmd 只是「同一条命令在不同平台的写法」的分流键，值仍是要直接执行的
/// 命令字符串（不起 shell、不当脚本解释），与 [install] 里的 sh/cmd 脚本路径不同。
/// TOML 写法：
///   start = "webui"                          # 通用
///   start.sh = "./webui"                     # Unix 执行的命令
///   start.cmd = "webui.exe"                  # Windows 执行的命令
///   （sh/cmd 可只写一个；两者都不写等于没有该命令）
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum CommandSpec {
    Plain(String),
    ByPlatform {
        sh: Option<String>,
        cmd: Option<String>,
    },
}

impl CommandSpec {
    /// 按当前系统分流：Windows 取 cmd，其余取 sh；未配置当前平台则返回 None。
    pub fn resolve(&self) -> Option<String> {
        match self {
            CommandSpec::Plain(s) => Some(s.clone()),
            CommandSpec::ByPlatform { sh, cmd } => {
                #[cfg(windows)]
                {
                    let _ = sh; // Windows 只取 cmd，sh 在该平台未使用
                    cmd.clone()
                }
                #[cfg(not(windows))]
                {
                    let _ = cmd; // 非 Windows 只取 sh，cmd 在该平台未使用
                    sh.clone()
                }
            }
        }
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct RunTable {
    pub start: Option<CommandSpec>,
    pub stop: Option<CommandSpec>,
    pub restart: Option<CommandSpec>,
    pub reload: Option<CommandSpec>,
    /// 兼容旧写法 [run] command.start = "..."（同样支持 sh/cmd 分流）
    pub command: Option<LegacyCommands>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct LegacyCommands {
    pub start: Option<CommandSpec>,
    pub stop: Option<CommandSpec>,
    pub restart: Option<CommandSpec>,
    pub reload: Option<CommandSpec>,
}

impl RunTable {
    /// 优先新写法（扁平 start），回退旧写法（command.start），按平台解析成实际命令。
    fn pick(primary: Option<&CommandSpec>, legacy: Option<&CommandSpec>) -> Option<String> {
        primary
            .and_then(|c| c.resolve())
            .or_else(|| legacy.and_then(|c| c.resolve()))
    }

    pub fn start(&self) -> Option<String> {
        Self::pick(
            self.start.as_ref(),
            self.command.as_ref().and_then(|c| c.start.as_ref()),
        )
    }
    pub fn stop(&self) -> Option<String> {
        Self::pick(
            self.stop.as_ref(),
            self.command.as_ref().and_then(|c| c.stop.as_ref()),
        )
    }
    pub fn restart(&self) -> Option<String> {
        Self::pick(
            self.restart.as_ref(),
            self.command.as_ref().and_then(|c| c.restart.as_ref()),
        )
    }
    pub fn reload(&self) -> Option<String> {
        Self::pick(
            self.reload.as_ref(),
            self.command.as_ref().and_then(|c| c.reload.as_ref()),
        )
    }
}

impl Manifest {
    /// 从插件目录加载（目录内含 manifest.toml）。plugin.rs 用。
    pub fn load(plugin_dir: &Path) -> anyhow::Result<Self> {
        Self::load_from_file(&plugin_dir.join("manifest.toml"))
    }

    /// 从明确的 manifest.toml 文件路径加载。install.rs 用——
    /// 包内 manifest 可能在根目录或 general/ 下，已由 locate_manifest 定位到具体文件，
    /// 不能再当目录拼一次 manifest.toml。
    pub fn load_from_file(path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("读取 manifest {} 失败: {}", path.display(), e))?;
        let expanded = expand_env_in_toml(&raw);
        let m: Manifest = toml::from_str(&expanded)
            .map_err(|e| anyhow::anyhow!("{}", explain_toml_err(&expanded, path, &e)))?;
        Ok(m)
    }

    /// 按插件 id 读取帮助文本（优先 [info].help，回退 desc）。
    /// 目录名优先取 plugins.toml 的 dir 映射，否则等于 id；找不到清单返回 None。
    pub fn help_for(plugins_dir: &Path, base_dir: &Path, plugin_id: &str) -> Option<String> {
        let dir_name = load_plugins(base_dir)
            .ok()
            .and_then(|entries| entries.into_iter().find(|e| e.id == plugin_id))
            .map(|e| e.dir_name().to_string())
            .unwrap_or_else(|| plugin_id.to_string());
        let candidates = [
            plugins_dir.join(&dir_name).join("manifest.toml"),
            plugins_dir.join(plugin_id).join("manifest.toml"),
        ];
        for path in candidates {
            if let Ok(m) = Manifest::load_from_file(&path) {
                if m.info.id == plugin_id {
                    return Some(m.info.help_or_desc().to_string());
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expand_double_quoted() {
        std::env::set_var("MLBOT_TEST_HOME", "/home/mineleng");
        let src = r#"connect.event.uri = "unix:$MLBOT_TEST_HOME/123.sock""#;
        let out = expand_env_in_toml(src);
        assert_eq!(out, r#"connect.event.uri = "unix:/home/mineleng/123.sock""#);
        std::env::remove_var("MLBOT_TEST_HOME");
    }

    #[test]
    fn keep_single_quoted_literal() {
        std::env::set_var("MLBOT_TEST_HOME", "/home/mineleng");
        let src = "connect.event.uri = 'unix:$MLBOT_TEST_HOME/123.sock'";
        let out = expand_env_in_toml(src);
        assert_eq!(out, "connect.event.uri = 'unix:$MLBOT_TEST_HOME/123.sock'");
        std::env::remove_var("MLBOT_TEST_HOME");
    }

    #[test]
    fn brace_form_and_unset() {
        let src = r#"a = "${MLBOT_TEST_UNSET}/x" b = "$MLBOT_TEST_UNSET2""#;
        let out = expand_env_in_toml(src);
        assert_eq!(out, r#"a = "/x" b = """#);
    }

    #[test]
    fn comment_not_expanded() {
        std::env::set_var("MLBOT_TEST_HOME", "/home/x");
        let src = r#"# note $MLBOT_TEST_HOME
k = "v""#;
        let out = expand_env_in_toml(src);
        assert!(out.contains("# note $MLBOT_TEST_HOME"));
        std::env::remove_var("MLBOT_TEST_HOME");
    }
}
