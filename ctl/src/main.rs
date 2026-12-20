//! mlbotctl：通过万能 socket（真 WebSocket）发控制命令。
//!
//! 地址解析优先级（高 -> 低）：
//!   1. --socket <addr>
//!   2. MLBOT_SOCKET（ws://unix:/path | ws://host:port，也兼容裸 unix:/path | tcp://host:port）
//!   3. MLBOT_CONFIG 目录（默认 /etc/mlbot）下 config.toml 的 connect.event.uri
//!   4. 默认 /run/mlbot/mlbot.sock
//!
//! 用法：
//!   mlbotctl [--socket <addr>] plugins install <archive> [--into <dir>]
//!   mlbotctl [--socket <addr>] plugins enable|disable|start|stop|restart|reload|remove|uninstall <id>
//!   mlbotctl [--socket <addr>] plugins commands [插件id]     # 列出已注册指令及注册插件
//!   mlbotctl [--socket <addr>] stop|restart|reload
//!   mlbotctl [--socket <addr>] register [capabilities-json]
//!   mlbotctl [--socket <addr>] raw <json>

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixStream};
use tokio_tungstenite::tungstenite::Message;

/// trait 对象只能有一个非 auto trait，合并成一个新 trait 再装箱。
trait AsyncDuplex: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> AsyncDuplex for T {}

type Ws = tokio_tungstenite::WebSocketStream<Box<dyn AsyncDuplex>>;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut socket_override: Option<String> = None;
    let mut rest: Vec<String> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--socket" && i + 1 < args.len() {
            socket_override = Some(args[i + 1].clone());
            i += 2;
            continue;
        }
        rest.push(args[i].clone());
        i += 1;
    }
    if rest.is_empty() {
        usage();
        std::process::exit(2);
    }

    let addr = match socket_override {
        Some(a) => normalize_addr(&a),
        None => resolve_socket(),
    };
    let mut ws = connect_ws(&addr).await?;

    match rest[0].as_str() {
        "plugins" => plugins_cmd(&rest[1..], &mut ws).await,
        "stop" | "restart" | "reload" => ctl_lifecycle(&rest[0], &mut ws).await,
        "register" => {
            let caps = rest
                .get(1)
                .cloned()
                .unwrap_or_else(|| "[\"event\"]".to_string());
            let env: serde_json::Value = serde_json::from_str(&format!(
                r#"{{"type":"register","id":"ctl","capabilities":{caps}}}"#
            ))?;
            ws.send(Message::Text(wrap_env(env))).await?;
            print_next_text(&mut ws).await
        }
        "raw" => {
            let json = rest
                .get(1)
                .ok_or_else(|| anyhow::anyhow!("raw 需要一段 JSON 帧"))?;
            // raw 传裸 Envelope；若已带顶层 {type,data} 则原样透传，否则包一层。
            let v: serde_json::Value = serde_json::from_str(json)?;
            let wrapped = if v.get("data").is_some()
                && matches!(
                    v.get("type").and_then(|t| t.as_str()),
                    Some("event") | Some("onebot:v11")
                ) {
                json.clone()
            } else {
                wrap_env(v)
            };
            ws.send(Message::Text(wrapped)).await?;
            print_next_text(&mut ws).await
        }
        other => {
            eprintln!("未知子命令: {other}");
            usage();
            std::process::exit(2);
        }
    }
}

async fn connect_ws(addr: &str) -> Result<Ws> {
    let stream: Box<dyn AsyncDuplex> = if let Some(rest) = addr.strip_prefix("tcp://") {
        Box::new(TcpStream::connect(rest).await?)
    } else {
        let path = addr
            .trim_start_matches("unix://")
            .trim_start_matches("unix:");
        Box::new(UnixStream::connect(path).await?)
    };
    let (ws, _) = tokio_tungstenite::client_async("ws://localhost/", stream)
        .await
        .context("WebSocket 握手失败（框架是否已升级为真 WS？）")?;
    Ok(ws)
}

/// 统一端点：所有 Envelope 帧顶层包一层 {"type":"event","data":<envelope>}。
fn wrap_env(v: serde_json::Value) -> String {
    serde_json::json!({ "type": "event", "data": v }).to_string()
}

/// 从回包的包装层取出 data（只认 type="event"）。
fn unwrap_env(text: &str) -> Option<serde_json::Value> {
    let v: serde_json::Value = serde_json::from_str(text.trim()).ok()?;
    if v.get("type").and_then(|t| t.as_str()) == Some("event") {
        v.get("data").cloned()
    } else {
        None
    }
}

async fn print_next_text(ws: &mut Ws) -> Result<()> {
    while let Some(msg) = ws.next().await {
        if let Message::Text(t) = msg? {
            if let Some(data) = unwrap_env(&t) {
                println!("{data}");
            } else {
                println!("{t}");
            }
            return Ok(());
        }
    }
    anyhow::bail!("连接关闭，未收到回包")
}

/// 收 command_list_resp，按「指令 -> 插件」逐行打印（--json 之外的人类可读输出）。
async fn wait_command_list(ws: &mut Ws, id: &str) -> Result<()> {
    loop {
        let Some(msg) = ws.next().await else {
            anyhow::bail!("连接关闭，未收到回包");
        };
        let Message::Text(text) = msg? else { continue };
        let Some(v) = unwrap_env(&text) else {
            continue;
        };
        if v.get("type").and_then(|t| t.as_str()) != Some("command_list_resp") {
            continue;
        }
        if v.get("id").and_then(|t| t.as_str()) != Some(id) {
            continue;
        }
        let cmds = v
            .get("data")
            .and_then(|d| d.get("commands"))
            .and_then(|c| c.as_array());
        match cmds {
            Some(list) if !list.is_empty() => {
                for item in list {
                    let cmd = item.get("command").and_then(|c| c.as_str()).unwrap_or("?");
                    let plugin = item.get("plugin").and_then(|p| p.as_str()).unwrap_or("?");
                    println!("{cmd} -> {plugin}");
                }
            }
            _ => println!("（暂无已注册指令）"),
        }
        return Ok(());
    }
}

// ---- plugins 子命令 ----

async fn plugins_cmd(args: &[String], ws: &mut Ws) -> Result<()> {
    let Some(op) = args.first() else {
        eprintln!("plugins 需要子操作");
        usage();
        std::process::exit(2);
    };
    match op.as_str() {
        "install" => plugins_install(&args[1..], ws).await,
        "commands" => {
            let plugin_id = args.get(1).map(|s| s.to_string());
            let id = uuid::Uuid::new_v4().to_string();
            let mut obj = serde_json::json!({
                "type": "command_list",
                "id": id,
            });
            if let Some(p) = plugin_id {
                obj["plugin_id"] = serde_json::Value::String(p);
            }
            ws.send(Message::Text(wrap_env(obj))).await?;
            wait_command_list(ws, &id).await
        }
        "enable" | "disable" | "start" | "stop" | "restart" | "reload" | "remove" | "uninstall" => {
            let plugin_id = args
                .get(1)
                .ok_or_else(|| anyhow::anyhow!("plugins {op} 需要插件 id"))?;
            let norm_op = if op == "uninstall" { "remove" } else { op };
            let id = uuid::Uuid::new_v4().to_string();
            let frame = serde_json::json!({
                "type": "plugin_ctl",
                "id": id,
                "op": norm_op,
                "plugin_id": plugin_id,
            });
            ws.send(Message::Text(wrap_env(frame))).await?;
            wait_ack(ws, "plugin_ctl_resp", &id).await?;
            println!("{norm_op} {plugin_id}: ok");
            Ok(())
        }
        other => anyhow::bail!("未知 plugins 操作 {other}"),
    }
}

/// 流式安装：begin(文本) -> 二进制帧(16B UUID + 归档) -> end(文本) -> 收进度/结果。
async fn plugins_install(args: &[String], ws: &mut Ws) -> Result<()> {
    let archive = args
        .first()
        .ok_or_else(|| anyhow::anyhow!("plugins install 需要归档路径"))?;
    let path = PathBuf::from(archive);
    let file_meta = std::fs::metadata(&path)
        .with_context(|| format!("读取归档 {} 元数据失败", path.display()))?;
    anyhow::ensure!(
        file_meta.is_file() && file_meta.len() > 0,
        "归档不是非空文件"
    );
    let compressed_size = file_meta.len();

    let encoding = detect_encoding(&path);
    let into = parse_flag(args, "--into").map(PathBuf::from);

    // 两遍流式读文件，永不整包入内存：
    //   第一遍算 sha256 + 估算解压后大小（各 64KB 缓冲）；
    //   第二遍按 CHUNK_SIZE 分片发送。
    let sha256 = sha256_file(&path)?;
    let id = uuid::Uuid::new_v4().to_string();

    let mut begin = serde_json::json!({
        "type": "install_begin",
        "id": id,
        "encoding": encoding,
        "framing": "seq",
        "compressed_size": compressed_size,
        "sha256": sha256,
    });
    // 声明解压后大小，让框架的 unpack 阶段进度百分比有意义（仅估算，不参与安全校验）。
    if let Some(u) = estimate_uncompressed_size(&path, encoding) {
        begin["uncompressed_size"] = serde_json::Value::from(u);
    }
    if let Some(dir) = &into {
        begin["into"] = serde_json::Value::String(dir.display().to_string());
    }
    ws.send(Message::Text(wrap_env(begin))).await?;

    let session_hex = wait_begin_session(ws, &id).await?;
    let session = hex::decode(&session_hex).context("begin 返回的 session 不是合法 hex")?;
    anyhow::ensure!(session.len() == 16, "session 必须是 16 字节");

    // 分片发送：每帧 = [16B UUID][4B seq BE][1B flags][chunk]，flags bit0=FIN。
    // BufReader 预读一块以判断当前片是否为最后一片，只在末片置 FIN。
    let mut reader = BufReader::with_capacity(CHUNK_SIZE, File::open(&path)?);
    let mut buf = vec![0u8; CHUNK_SIZE];
    let mut seq: u32 = 0;
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let fin = reader.fill_buf()?.is_empty();
        let mut payload = Vec::with_capacity(16 + 5 + n);
        payload.extend_from_slice(&session);
        payload.extend_from_slice(&seq.to_be_bytes());
        payload.push(if fin { 1 } else { 0 });
        payload.extend_from_slice(&buf[..n]);
        ws.send(Message::Binary(payload)).await?;
        seq = seq.wrapping_add(1);
    }
    // 若文件为空（理论上 metadata 已排除），补一个空 FIN 片让服务端可以结束。
    if seq == 0 {
        let mut payload = Vec::with_capacity(21);
        payload.extend_from_slice(&session);
        payload.extend_from_slice(&0u32.to_be_bytes());
        payload.push(1);
        ws.send(Message::Binary(payload)).await?;
    }

    let end = serde_json::json!({
        "type": "install_end",
        "id": id,
        "session": session_hex,
    });
    ws.send(Message::Text(wrap_env(end))).await?;

    loop {
        let Some(msg) = ws.next().await else {
            anyhow::bail!("连接关闭，未收到安装结果");
        };
        let Message::Text(text) = msg? else { continue };
        let Some(v) = unwrap_env(&text) else {
            continue;
        };
        match v.get("type").and_then(|t| t.as_str()) {
            Some("install_progress") => {
                if v.get("id").and_then(|x| x.as_str()) != Some(id.as_str()) {
                    continue;
                }
                let phase = v
                    .get("phase")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                let pct = v.get("percent").and_then(|x| x.as_u64()).unwrap_or(0);
                eprintln!("\r[{phase}] {pct}%");
            }
            Some("install_error") => {
                let code = v.get("code").and_then(|x| x.as_str()).unwrap_or("error");
                let err = v.get("msg").and_then(|x| x.as_str()).unwrap_or("未知错误");
                anyhow::bail!("安装失败 [{code}]: {err}");
            }
            Some("install_resp") => {
                if v.get("id").and_then(|x| x.as_str()) != Some(id.as_str()) {
                    continue;
                }
                if v.get("ok").and_then(|x| x.as_bool()).unwrap_or(false) {
                    println!("{}", v.get("dir").and_then(|x| x.as_str()).unwrap_or(""));
                    return Ok(());
                }
                let err = v
                    .get("error")
                    .and_then(|x| x.as_str())
                    .unwrap_or("未知错误");
                anyhow::bail!("安装失败: {err}");
            }
            _ => {}
        }
    }
}

async fn wait_begin_session(ws: &mut Ws, id: &str) -> Result<String> {
    loop {
        let Some(msg) = ws.next().await else {
            anyhow::bail!("连接关闭，未收到 install_begin_resp");
        };
        let Message::Text(text) = msg? else { continue };
        let Some(v) = unwrap_env(&text) else {
            continue;
        };
        if v.get("type").and_then(|t| t.as_str()) != Some("install_begin_resp") {
            continue;
        }
        if v.get("id").and_then(|t| t.as_str()) != Some(id) {
            continue;
        }
        if v.get("ok").and_then(|o| o.as_bool()).unwrap_or(false) {
            return v
                .get("session")
                .and_then(|s| s.as_str())
                .map(str::to_string)
                .context("begin 回包缺少 session");
        }
        let err = v
            .get("error")
            .and_then(|e| e.as_str())
            .unwrap_or("未知错误");
        anyhow::bail!("开始安装失败: {err}");
    }
}

async fn wait_ack(ws: &mut Ws, want_type: &str, id: &str) -> Result<()> {
    loop {
        let Some(msg) = ws.next().await else {
            anyhow::bail!("连接关闭，未收到回包");
        };
        let Message::Text(text) = msg? else { continue };
        let Some(v) = unwrap_env(&text) else {
            continue;
        };
        if v.get("type").and_then(|t| t.as_str()) != Some(want_type) {
            continue;
        }
        if v.get("id").and_then(|t| t.as_str()) != Some(id) {
            continue;
        }
        if v.get("ok").and_then(|o| o.as_bool()).unwrap_or(false) {
            return Ok(());
        }
        let err = v
            .get("error")
            .and_then(|e| e.as_str())
            .unwrap_or("未知错误");
        anyhow::bail!("操作失败: {err}");
    }
}

async fn ctl_lifecycle(op: &str, ws: &mut Ws) -> Result<()> {
    let id = uuid::Uuid::new_v4().to_string();
    let frame = serde_json::json!({
        "type": "ctl_cmd",
        "id": id,
        "op": op,
    });
    ws.send(Message::Text(wrap_env(frame))).await?;
    wait_ack(ws, "ctl_resp", &id).await?;
    println!("{op}: ok");
    Ok(())
}

fn parse_flag(args: &[String], flag: &str) -> Option<String> {
    args.iter()
        .position(|x| x == flag)
        .and_then(|p| args.get(p + 1))
        .cloned()
}

/// 仅用于声明进度分母（粗略估算），框架侧仍以独立限额为准，不信任此值。
/// tar.gz 解压统计解压后字节；zip 累加 entry 大小；tar 近似等于原大小。
/// 客户端估算也设上限，避免自己先被解压炸弹打爆。
const ESTIMATE_CAP: u64 = 1024 * 1024 * 1024;
/// 分片大小：256 KiB。峰值内存 ≈ 2 个分片缓冲，与归档总大小无关。
const CHUNK_SIZE: usize = 256 * 1024;

/// 流式计算文件 sha256（64KB 缓冲，不整包入内存）。
fn sha256_file(path: &PathBuf) -> Result<String> {
    let mut reader = BufReader::with_capacity(64 * 1024, File::open(path)?);
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// 仅用于声明进度分母（粗略估算），框架侧仍以独立限额为准，不信任此值。
/// 按路径流式读取；客户端估算也设上限，避免自己先被解压炸弹打爆。
fn estimate_uncompressed_size(path: &PathBuf, encoding: &str) -> Option<u64> {
    match encoding {
        "tar.gz" => {
            let gz = flate2::read::GzDecoder::new(File::open(path).ok()?);
            let mut reader = BufReader::with_capacity(64 * 1024, gz);
            let mut buf = [0u8; 64 * 1024];
            let mut total = 0u64;
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => return Some(total),
                    Ok(n) => {
                        total = total.saturating_add(n as u64);
                        if total > ESTIMATE_CAP {
                            return None;
                        }
                    }
                    Err(_) => return None,
                }
            }
        }
        "tar" => std::fs::metadata(path).ok().map(|m| m.len()),
        "zip" => {
            // zip 需随机访问目录尾，直接用 File（不整包入内存），只读各 entry 元数据。
            let file = File::open(path).ok()?;
            let mut ar = zip::ZipArchive::new(file).ok()?;
            let mut total = 0u64;
            for i in 0..ar.len() {
                total = total.saturating_add(ar.by_index(i).ok()?.size());
                if total > ESTIMATE_CAP {
                    return None;
                }
            }
            Some(total)
        }
        _ => None,
    }
}

fn detect_encoding(path: &PathBuf) -> &'static str {
    let name = path.to_string_lossy().to_ascii_lowercase();
    if name.ends_with(".tar.gz") || name.ends_with(".tgz") {
        "tar.gz"
    } else if name.ends_with(".tar") {
        "tar"
    } else {
        "zip"
    }
}

fn usage() {
    eprintln!("用法:");
    eprintln!("  mlbotctl [--socket <addr>] plugins install <archive> [--into <dir>]");
    eprintln!("  mlbotctl [--socket <addr>] plugins enable|disable|start|stop|restart|reload|remove|uninstall <id>");
    eprintln!("  mlbotctl [--socket <addr>] plugins commands [插件id]  # 列出已注册指令及注册插件");
    eprintln!("  mlbotctl [--socket <addr>] stop|restart|reload    # 操作框架自身");
    eprintln!("  mlbotctl [--socket <addr>] register [capabilities-json]");
    eprintln!("  mlbotctl [--socket <addr>] raw <json>");
    eprintln!(
        "地址优先级: --socket > MLBOT_SOCKET > MLBOT_CONFIG/config.toml > /run/mlbot/mlbot.sock"
    );
}

fn resolve_socket() -> String {
    if let Ok(s) = std::env::var("MLBOT_SOCKET") {
        if !s.trim().is_empty() {
            return normalize_addr(s.trim());
        }
    }
    let dir = std::env::var("MLBOT_CONFIG").unwrap_or_else(|_| "/etc/mlbot".to_string());
    let path = std::path::Path::new(&dir).join("config.toml");
    if let Ok(raw) = std::fs::read_to_string(&path) {
        if let Ok(root) = toml::from_str::<toml::Value>(&raw) {
            if let Some(uri) = event_uri(&root) {
                let expanded = expand_str(&uri, &root);
                return normalize_addr(&expanded);
            }
        }
    }
    default_socket()
}

fn event_uri(root: &toml::Value) -> Option<String> {
    let uri = root.get("connect")?.get("event")?.get("uri")?;
    match uri {
        toml::Value::String(s) => Some(s.clone()),
        toml::Value::Array(a) => a.first().and_then(|v| v.as_str()).map(|s| s.to_string()),
        _ => None,
    }
}

fn expand_str(src: &str, root: &toml::Value) -> String {
    let cs: Vec<char> = src.chars().collect();
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < cs.len() {
        if cs[i] != '$' {
            out.push(cs[i]);
            i += 1;
            continue;
        }
        let (name, consumed) = read_var_name(&cs, i + 1);
        match name {
            Some(n) => {
                let val = if let Some(path) = n.strip_prefix("CONFIG_") {
                    config_path(root, path)
                } else {
                    std::env::var(&n).ok()
                };
                match val {
                    Some(v) => {
                        out.push_str(&v);
                        i += consumed;
                    }
                    None => {
                        out.push(cs[i]);
                        i += 1;
                    }
                }
            }
            None => {
                out.push(cs[i]);
                i += 1;
            }
        }
    }
    out
}

fn read_var_name(cs: &[char], start: usize) -> (Option<String>, usize) {
    if start >= cs.len() {
        return (None, 1);
    }
    if cs[start] == '{' {
        let mut j = start + 1;
        let mut name = String::new();
        while j < cs.len() && cs[j] != '}' {
            name.push(cs[j]);
            j += 1;
        }
        if j < cs.len() && !name.is_empty() {
            return (Some(name), j - start + 2);
        }
        return (None, 1);
    }
    if cs[start].is_ascii_alphabetic() || cs[start] == '_' {
        let mut j = start;
        let mut name = String::new();
        while j < cs.len() && (cs[j].is_ascii_alphanumeric() || cs[j] == '_') {
            name.push(cs[j]);
            j += 1;
        }
        return (Some(name), j - start + 1);
    }
    (None, 1)
}

fn config_path(root: &toml::Value, path: &str) -> Option<String> {
    let mut cur = root;
    for seg in path.split('.') {
        cur = cur.get(seg)?;
    }
    match cur {
        toml::Value::String(s) => Some(s.clone()),
        toml::Value::Integer(n) => Some(n.to_string()),
        toml::Value::Boolean(b) => Some(b.to_string()),
        _ => None,
    }
}

fn normalize_addr(addr: &str) -> String {
    let s = addr.trim();
    let s = s
        .strip_prefix("ws://")
        .or_else(|| s.strip_prefix("http://"))
        .unwrap_or(s);
    if let Some(rest) = s.strip_prefix("unix:") {
        let path = rest.strip_prefix("//").unwrap_or(rest);
        format!("unix:{path}")
    } else if let Some(rest) = s.strip_prefix("tcp://") {
        format!("tcp://{rest}")
    } else if s
        .rsplit_once(':')
        .map(|(h, p)| !h.is_empty() && !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
        .unwrap_or(false)
    {
        // ws://host:port 剥掉 scheme 后残留的 host:port -> TCP
        format!("tcp://{s}")
    } else {
        format!("unix:{s}")
    }
}

fn default_socket() -> String {
    if cfg!(windows) {
        let base = std::env::var_os("LOCALAPPDATA")
            .or_else(|| std::env::var_os("TEMP"))
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        let sock = base.join("Temp").join("mlbot").join("mlbot.sock");
        format!("unix:{}", sock.to_string_lossy().replace('\\', "/"))
    } else {
        "unix:/run/mlbot/mlbot.sock".to_string()
    }
}
