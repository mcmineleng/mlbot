//! 配置解析：config.toml / plugins.toml / manifest.toml。
//! 关键点：所有 *.uri 支持「单值字符串」或「字符串数组」两种形态；
//! 数组时绑定多个位置，MLBOT_SOCKET 取第一个。

use std::path::{Path, PathBuf};

use serde::Deserialize;

/// 一个监听/连接端点，由 uri 字符串解析而来。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    /// tcp://host:port
    Tcp { host: String, port: u16 },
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
            Endpoint::Tcp { host, port } => format!("tcp://{}:{}", host, port),
            Endpoint::Unix { path } => format!("unix:{}", path),
            #[cfg(unix)]
            Endpoint::Fd { fd } => format!("unix:fd:{}", fd),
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

/// raw 端点剩余串解析（无显式协议前缀时）：fd: 仅 Unix；绝对/盘符/相对路径 -> Unix；其余 -> tcp。
fn parse_raw_rest(rest: &str, base: &Path) -> anyhow::Result<Endpoint> {
    #[cfg(unix)]
    if let Some(fd) = rest.strip_prefix("fd:") {
        return Ok(Endpoint::Fd { fd: fd.parse()? });
    }
    if is_unix_path(rest) || is_relative_path(rest) {
        return Ok(Endpoint::Unix { path: normalize_unix_path(rest, base) });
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
    let (host, port) = rest
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("tcp 地址缺少端口: {}", rest))?;
    Ok(Endpoint::Tcp { host: host.to_string(), port: port.parse()? })
}

fn parse_unix_or_fd(rest: &str, base: &Path) -> anyhow::Result<Endpoint> {
    #[cfg(unix)]
    if let Some(fd) = rest.strip_prefix("fd:") {
        return Ok(Endpoint::Fd { fd: fd.parse()? });
    }
    Ok(Endpoint::Unix { path: normalize_unix_path(rest, base) })
}

/// 归一化 UDS 路径：反斜杠统一成 /；相对路径相对 base（MLBOT_CONFIG）展开为绝对路径。
fn normalize_unix_path(s: &str, base: &Path) -> String {
    let norm = normalize_path(s);
    let p = std::path::Path::new(&norm);
    if p.is_relative() {
        base.join(p)
            .to_string_lossy()
            .replace('\\', "/")
    } else {
        norm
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
    command: Option<CommandTable>,
}

#[derive(Debug, Deserialize)]
struct ConnectTable {
    http: Option<UriTable>,
    event: Option<UriTable>,
    adapter: Option<UriTable>,
}

#[derive(Debug, Clone, Deserialize, Default)]
struct UriTable {
    uri: Option<UriValue>,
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
    pub adapter: Vec<SchemeEndpoint>,
    pub plugins_dir: PathBuf,
    pub exit_signal: String,
    pub exit_timeout_secs: u64,
    pub command_prefix: String,
    /// 传给插件的 MLBOT_SOCKET（event 第一个端点的 socket 表述）
    pub mlbot_socket: String,
    pub base_dir: PathBuf,
}

impl Config {
    /// 从 MLBOT_CONFIG 目录加载 config.toml。
    pub fn load() -> anyhow::Result<Self> {
        let dir = std::env::var("MLBOT_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("/etc/mlbot"));
        let path = dir.join("config.toml");
        let raw = std::fs::read_to_string(&path)
            .map_err(|e| anyhow::anyhow!("读取配置 {} 失败: {}", path.display(), e))?;
        let rc: RawConfig = toml::from_str(&raw)?;

        let http = rc.connect.as_ref().and_then(|c| c.http.as_ref())
            .and_then(|h| h.uri.as_ref())
            .map(|u| u.parse_all(&dir)).transpose()?.unwrap_or_default();
        let event = rc.connect.as_ref().and_then(|c| c.event.as_ref())
            .and_then(|h| h.uri.as_ref())
            .map(|u| u.parse_all(&dir)).transpose()?.unwrap_or_default();
        let adapter = rc.connect.as_ref().and_then(|c| c.adapter.as_ref())
            .and_then(|h| h.uri.as_ref())
            .map(|u| u.parse_all(&dir)).transpose()?.unwrap_or_default();

        if event.is_empty() {
            anyhow::bail!("connect.event.uri 必须至少配置一个（万能 socket 总线）");
        }

        let plugins_dir_raw = rc.plugins.as_ref().and_then(|p| p.dir.clone())
            .unwrap_or_else(|| "plugins".to_string());
        let plugins_dir = resolve_path(&dir, &plugins_dir_raw);

        let exit_signal = rc.plugins.as_ref().and_then(|p| p.exit.clone())
            .unwrap_or_else(|| "SIGTERM".to_string());
        let exit_timeout_secs = rc.plugins.as_ref().and_then(|p| p.exit_timeout_secs).unwrap_or(5);
        let command_prefix = rc.command.as_ref().and_then(|c| c.prefix.clone()).unwrap_or_else(|| "/".to_string());

        // MLBOT_SOCKET = event 第一个端点
        let mlbot_socket = event[0].as_socket_str();

        Ok(Self {
            http, event, adapter,
            plugins_dir, exit_signal, exit_timeout_secs, command_prefix,
            mlbot_socket,
            base_dir: dir,
        })
    }
}

fn resolve_path(base: &Path, p: &str) -> PathBuf {
    let pb = PathBuf::from(p);
    if pb.is_absolute() { pb } else { base.join(pb) }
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
}

impl PluginEntry {
    /// 目录名：dir 省略时取 id。
    pub fn dir_name(&self) -> &str {
        self.dir.as_deref().unwrap_or(&self.id)
    }
}

pub fn load_plugins(base_dir: &Path) -> anyhow::Result<Vec<PluginEntry>> {
    let path = base_dir.join("plugins.toml");
    let raw = std::fs::read_to_string(&path)
        .map_err(|e| anyhow::anyhow!("读取 {} 失败: {}", path.display(), e))?;
    let rp: RawPlugins = toml::from_str(&raw)?;
    Ok(rp.plugins.unwrap_or_default())
}

// ---- manifest.toml（各插件目录内） ----

#[derive(Debug, Clone, Deserialize)]
pub struct Manifest {
    pub info: ManifestInfo,
    pub run: Option<RunTable>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ManifestInfo {
    pub id: String,
    pub name: Option<String>,
    pub author: Option<String>,
    pub desc: Option<String>,
    pub descfile: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct RunTable {
    pub start: Option<String>,
    pub stop: Option<String>,
    pub restart: Option<String>,
    pub reload: Option<String>,
}

impl Manifest {
    pub fn load(plugin_dir: &Path) -> anyhow::Result<Self> {
        let path = plugin_dir.join("manifest.toml");
        let raw = std::fs::read_to_string(&path)
            .map_err(|e| anyhow::anyhow!("读取 manifest {} 失败: {}", path.display(), e))?;
        let m: Manifest = toml::from_str(&raw)?;
        Ok(m)
    }
}
