//! WebUI 插件：声明 http 能力，以**根路由模式**接管 "/"（http_root）。
//! 根路由把自己置于最底层、不覆盖已有路由：任何没有被其它插件更具体路由命中的请求，
//! 都会落到本插件。目前仍只回一条文本 `<h1>Hello MLBot!</h1>`，但加了 HTTP Basic 认证。
//!
//! 启动时先经万能 socket 的 KV 接口读凭据：
//!   * `password` 为空 -> 生成 UUID v4 当真实密码，bcrypt(hash) 后写回 KV，
//!     并发一条 i18n 拼句的日志，把真实密码直接放在 msg 末尾提示用户及时修改；
//!   * `username` 为空 -> 默认写 "admin"，不提示。
//! 之后 Basic Auth 用 KV 里的用户名 + bcrypt hash 校验（明文密码只在生成那条日志里出现）。
//!
//! 运行前需由主程序拉起并注入 MLBOT_SOCKET；也可手动：
//!   MLBOT_SOCKET=ws://unix:./test/test.sock cargo run --manifest-path plugins/webui/Cargo.toml

use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt;

const PLUGIN_ID: &str = "webui";
const BODY: &str = "<h1>Hello MLBot!</h1>";
const DEFAULT_USERNAME: &str = "admin";
/// 内置的插件 en_US 语言包（MessagePack），保证没有磁盘语言文件时也有英文兜底。
static EMBEDDED_WEBUI_EN_US: &[u8] = include_bytes!("../i18n/en_US.mp");
static WEBUI_I18N: OnceLock<std::collections::HashMap<String, String>> = OnceLock::new();

/// 从内嵌语言包查找文本，没有则返回 None。
fn i18n_lookup(code: &str) -> Option<String> {
    let map = WEBUI_I18N.get_or_init(|| {
        rmp_serde::from_slice::<std::collections::HashMap<String, String>>(EMBEDDED_WEBUI_EN_US)
            .unwrap_or_default()
    });
    map.get(code).cloned()
}

/// 生成随机密码那条日志的 msg 模板（国际化占位替换由框架完成）。
/// `${password.*}` 落在本插件命名空间 `plugin.webui.*`，`${global:punct.comma}`
/// 与 `${global:punct.colon}` 取框架的公共标点（中文全角、英文半角）；
/// 冒号之后由插件直接拼真实密码。
/// 生成随机密码那条日志的 msg 模板（国际化占位替换由框架完成）。
/// `${password.*}` 落在本插件命名空间 `plugin.webui.*`，`${global:punct.comma}`
/// 与 `${global:punct.colon}` 取框架的公共标点（中文全角、英文半角）；
/// 冒号之后由插件直接拼真实密码。
const GEN_PASSWORD_MSG: &str = "${password.no_set_text}${global:punct.comma}${password.gen_password} ${password.text}${global:punct.colon}";
/// 生成随机密码的 fallback 模板，当插件语言包没有对应文本时使用。
const GEN_PASSWORD_FALLBACK: &str = "No password set, a random password has been generated, please change it in time: Password";

/// 连接抽象：不用自造 trait 对象（AsyncReadExt/AsyncWriteExt 带 Self 返回类型，
/// 不 dyn 兼容），改用一个具体 enum 直接实现 AsyncRead + AsyncWrite。
enum Stream {
    Unix(UnixStream),
    Tcp(TcpStream),
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut *self {
            Stream::Unix(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            Stream::Tcp(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match &mut *self {
            Stream::Unix(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            Stream::Tcp(s) => std::pin::Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut *self {
            Stream::Unix(s) => std::pin::Pin::new(s).poll_flush(cx),
            Stream::Tcp(s) => std::pin::Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut *self {
            Stream::Unix(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            Stream::Tcp(s) => std::pin::Pin::new(s).poll_shutdown(cx),
        }
    }
}

type WsStream = tokio_tungstenite::WebSocketStream<Stream>;

/// 连接框架万能 socket（真正的 WebSocket，控制走文本帧）。
/// 框架注入的 MLBOT_SOCKET 显式带 ws://：ws://unix:/path -> UDS，ws://host:port -> TCP。
/// 同时兼容老写法 unix:/path | tcp://host:port | 裸路径。
async fn connect(sock: &str) -> Result<WsStream, Box<dyn std::error::Error>> {
    let s = sock
        .strip_prefix("ws://")
        .or_else(|| sock.strip_prefix("http://"))
        .unwrap_or(sock);
    let looks_host_port = s
        .rsplit_once(':')
        .map(|(h, p)| !h.is_empty() && !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
        .unwrap_or(false);
    let stream = if let Some(addr) = s.strip_prefix("tcp://") {
        Stream::Tcp(TcpStream::connect(addr).await?)
    } else if let Some(rest) = s.strip_prefix("unix:") {
        let path = rest.strip_prefix("//").unwrap_or(rest);
        Stream::Unix(UnixStream::connect(path).await?)
    } else if looks_host_port {
        Stream::Tcp(TcpStream::connect(s).await?)
    } else {
        // 裸路径（含 unix:/... 剥 scheme 后残留、相对路径等）。
        Stream::Unix(UnixStream::connect(s).await?)
    };
    let (ws, _) = tokio_tungstenite::client_async("ws://localhost/", stream).await?;
    Ok(ws)
}

/// 把带可选 fallback 的占位符 `${code["fallback text"]}` 转换成带语言代码的版本。
/// - 如果 `code` 在内嵌语言包里有对应文本，返回 `${code["translated text"]}`（框架会按当前语言替换）。
/// - 如果没有，返回 `${code["fallback text"]}`（框架会按当前语言替换，找不到就显示 fallback）。
/// - 如果没有 fallback，返回 `${code}`（框架按插件命名空间查，找不到原样保留）。
fn expand_with_fallback(code: &str) -> String {
    let mut out = String::new();
    let mut rest = code;
    
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[start..]);
            return out;
        };
        
        let placeholder = &after[..end];
        let (code, fallback) = if let Some((code, fb)) = placeholder.split_once("[") {
            if let Some(rest) = fb.strip_suffix("]") {
                (code, Some(rest))
            } else {
                (placeholder, None)
            }
        } else {
            (placeholder, None)
        };
        
        // 先查内嵌语言包，有就返回带翻译文本的占位符
        if let Some(translated) = i18n_lookup(code) {
            out.push_str(&format!("${{{translated}}}", translated = translated));
        } else if let Some(fb) = fallback {
            // 没有翻译但有 fallback，返回带 fallback 的占位符
            out.push_str(&format!("${{{code}[{fb}]}}", code = code, fb = fb));
        } else {
            // 都没有，返回原样占位符
            out.push_str(&format!("${{{placeholder}}}", placeholder = placeholder));
        }
        
        rest = &after[end + 1..];
    }
    
    out.push_str(rest);
    out
}
/// 万能 socket 的写半；共用一份，多任务写时加锁串行化。
type SockWriter = Arc<Mutex<futures_util::stream::SplitSink<WsStream, Message>>>;

/// 万能 socket 的读半；启动期做请求/响应时独占使用。
type WsReader = futures_util::stream::SplitStream<WsStream>;

/// 发一条控制帧（register / http_ready / log / kv_* 等），走 WS 文本帧。
/// 统一根端点协议：顶层严格两字段 {"type":"event","data":<Envelope>}。
async fn send_frame(w: &SockWriter, v: &Value) {
    let wrapped = json!({ "type": "event", "data": v });
    let mut guard = w.lock().await;
    if let Err(e) = guard.send(Message::Text(wrapped.to_string())).await {
        // 写到一半连接断了：此时已无法再经 socket 报日志，退回 stderr。
        eprintln!("[webui] 发送控制帧失败: {e}");
    }
}

/// 从回包的顶层包装里取出 data（只认 type="event"）。
/// 框架的 OB11 聚合帧（type="onebot:v11"）与插件无关，直接忽略。
fn unwrap_frame(line: &str) -> Option<Value> {
    let v: Value = serde_json::from_str(line.trim()).ok()?;
    if v.get("type").and_then(|t| t.as_str()) == Some("event") {
        v.get("data").cloned()
    } else {
        None
    }
}

/// 经万能 socket 发一条结构化日志（log 帧）。
/// 插件运行期的所有日志都走这里；只有连不上万能 socket（通道尚未建立）时才用 stderr。
async fn log_msg(w: &SockWriter, level: &str, msg: impl AsRef<str>) {
    // 上报契约：只需 type/level/target/msg，data 可空。
    // source（取连接注册的插件 id）、time/time_zone（取框架当前时刻与本地时区）一律由框架决定，不要上报。
    let v = json!({
        "type": "log",
        "level": level,
        "target": PLUGIN_ID,
        "target_msg": PLUGIN_ID,
        "msg": msg.as_ref(),
        "data": {},
    });
    send_frame(w, &v).await
}

/// 发一个需要回包的控制帧（kv_get / kv_edit），同步等匹配的 `<type>_resp`。
/// 启动阶段只有本任务在读 socket，其它帧（如 OB11 聚合帧）直接忽略；超时 5s 放弃。
async fn storage_request(
    w: &SockWriter,
    reader: &mut WsReader,
    typ: &str,
    extra: Value,
) -> Option<Value> {
    let id = uuid::Uuid::new_v4().to_string();
    let mut frame = json!({ "type": typ, "id": id });
    if let (Some(obj), Some(add)) = (frame.as_object_mut(), extra.as_object()) {
        for (k, x) in add {
            obj.insert(k.clone(), x.clone());
        }
    }
    send_frame(w, &frame).await;
    let expect = format!("{typ}_resp");
    let wait = async {
        while let Some(Ok(Message::Text(line))) = reader.next().await {
            let Some(data) = unwrap_frame(&line) else { continue };
            if data.get("type").and_then(|t| t.as_str()) == Some(expect.as_str())
                && data.get("id").and_then(|x| x.as_str()) == Some(id.as_str())
            {
                return Some(data);
            }
        }
        None
    };
    match tokio::time::timeout(Duration::from_secs(5), wait).await {
        Ok(v) => v,
        Err(_) => {
            let expect_str = expect.to_string();
            let msg = expand_with_fallback(&format!("${{log.wait_timeout}}{}", expect_str));
            log_msg(w, "error", msg).await;
            None
        }
    }
}

/// 启动时读 KV 凭据，必要时生成随机密码并写回。
#[derive(Clone)]
struct Auth {
    user: String,
    /// KV 里存的是 bcrypt hash，明文密码只有生成时那条日志里出现过。
    hash: String,
}

async fn init_credentials(w: &SockWriter, reader: &mut WsReader) -> Result<Auth, String> {
    // 不带 path 取整份 KV：一次拿到 password 与 username。
    let resp = storage_request(w, reader, "kv_get", json!({}))
        .await
        .ok_or_else(|| {
            let msg = expand_with_fallback("${log.kv_get_failed}${log.kv_no_reply}");
            msg
        })?;
    if resp.get("ok").and_then(Value::as_bool) != Some(true) {
        let error_msg = resp.get("error")
            .and_then(Value::as_str)
            .unwrap_or("${log.unknown_error}");
        let msg = expand_with_fallback(&format!("${{log.kv_get_failed}}{}", error_msg));
        return Err(msg);
    }
    let root = resp.get("data").cloned().unwrap_or_else(|| json!({}));
    let password = root.get("password").and_then(Value::as_str).unwrap_or("");
    let username = root.get("username").and_then(Value::as_str).unwrap_or("");

    // 用户名不存在也写 KV，但不提示。
    if username.is_empty() {
        match storage_request(
            w,
            reader,
            "kv_edit",
            json!({ "edit": { "username": DEFAULT_USERNAME } }),
        )
        .await
        {
            Some(r) if r.get("ok").and_then(Value::as_bool) == Some(true) => {}
            Some(r) => {
                let error_msg = r.get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("${log.unknown_error}");
                let error_msg_str = error_msg.to_string();
                let msg = expand_with_fallback(&format!("${{log.write_username_failed}}{}", error_msg_str));
                log_msg(w, "error", msg).await;
            }
            None => {
                let msg = expand_with_fallback("${log.write_username_failed}${log.kv_no_reply}");
                log_msg(w, "error", msg).await;
            }
        }
    }
    let user = if username.is_empty() {
        DEFAULT_USERNAME.to_string()
    } else {
        username.to_string()
    };

    let hash = if password.is_empty() {
        // UUID v4 当真实密码；bcrypt 的盐由 OS 随机数生成，uuid 只是被哈希的密码本体。
        let plain = uuid::Uuid::new_v4().to_string();
        let h = bcrypt::hash(plain.as_bytes(), bcrypt::DEFAULT_COST)
            .map_err(|e| {
                let e_str = e.to_string();
                let msg = expand_with_fallback(&format!("${{log.bcrypt_failed}}{}", e_str));
                msg
            })?;
        match storage_request(w, reader, "kv_edit", json!({ "edit": { "password": h } })).await {
            Some(r) if r.get("ok").and_then(Value::as_bool) == Some(true) => {}
            Some(r) => {
                let error_msg = r.get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("${log.unknown_error}");
                let error_msg_str = error_msg.to_string();
                let msg = expand_with_fallback(&format!("${{log.write_password_failed}}{}", error_msg_str));
                return Err(msg);
            }
            None => {
                let msg = expand_with_fallback("${log.write_password_failed}${log.kv_no_reply}");
                return Err(msg);
            }
        }
        // 只发这一条日志：占位符由框架按 plugin.webui.* 展开，真实密码直接拼在末尾。
        let no_set = i18n_lookup("password.no_set_text").unwrap_or_else(|| "No password set".to_string());
        let gen_pass = i18n_lookup("password.gen_password").unwrap_or_else(|| "a random password has been generated, please change it in time".to_string());
        let text = i18n_lookup("password.text").unwrap_or_else(|| "Password".to_string());
        let comma = i18n_lookup("global:punct.comma").unwrap_or_else(|| ",".to_string());
        let colon = i18n_lookup("global:punct.colon").unwrap_or_else(|| ":".to_string());
        let msg = format!("{}{} {}{} {}: {}", no_set, comma, gen_pass, colon, text, plain);
        log_msg(w, "warn", msg).await;
        h
    } else {
        password.to_string()
    };
    Ok(Auth { user, hash })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 唯一允许写 stderr 的场景：万能 socket 还没连上，log 通道尚不存在。
    let sock = std::env::var("MLBOT_SOCKET").expect("MLBOT_SOCKET 未设置");
    let conn = connect(&sock).await.expect("连接 MLBOT_SOCKET 失败");
    let (sink, mut source) = conn.split();
    let writer: SockWriter = Arc::new(Mutex::new(sink));

    // 注册：http 能力，根路由模式接管 "/"（兜底，不覆盖他人路由）
    let reg = json!({
        "type": "register",
        "id": PLUGIN_ID,
        "capabilities": ["http"],
        "routes": { "http_root": ["/"] }
    });
    send_frame(&writer, &reg).await;

    // 读注册回包，拿框架分配的独占 UDS 路径。
    // 回包同样是顶层 {"type":"event","data":<Envelope>}，先用 unwrap_frame 取 data。
    // 新框架的 register_ok 由 Envelope 的 tag 与结构体 r#type 各输出一次 "type"
    // （JSON 里出现两个同名键，后者覆盖前者），这里用 Value 解析、按 type 识别帧，
    // 跳过非 register_ok 的帧，兼容 type 重复。
    let mut http_sock: Option<String> = None;
    while let Some(Ok(Message::Text(line))) = source.next().await {
        let line_str = line.to_string();
        let msg = expand_with_fallback(&format!("${{log.register_ok}}{}", line_str));
        log_msg(&writer, "debug", msg).await;
        let v = match unwrap_frame(&line) {
            Some(v) => v,
            None => continue,
        };
        // 兼容 type 为 register_ok 的帧；若 frame 没带 type 但有 http_sock 也接受
        let is_ok = v.get("type").and_then(|t| t.as_str()) == Some("register_ok");
        if !is_ok {
            continue;
        }
        if let Some(s) = v.get("http_sock").and_then(|x| x.as_str()) {
            if !s.is_empty() {
                http_sock = Some(s.to_string());
                break;
            }
        }
        // register_ok 但 http_sock 为空（注册失败）：带上错误退出
        if let Some(err) = v.get("error").and_then(|e| e.as_str()) {
            let err_str = err.to_string();
            let msg = expand_with_fallback(&format!("${{log.register_failed}}{}", err_str));
            log_msg(&writer, "error", msg).await;
            return Ok(());
        }
    }
    let http_sock = match http_sock {
        Some(s) if !s.is_empty() => s,
        _ => {
            let msg = expand_with_fallback("${log.no_http_sock}");
            log_msg(&writer, "error", msg).await;
            return Ok(());
        }
    };

    // KV + i18n 功能测试：注册完成后立刻读 KV，必要时生成随机密码并上报日志。
    let auth = match init_credentials(&writer, &mut source).await {
        Ok(a) => Arc::new(a),
        Err(e) => {
            let e_str = e.to_string();
            let msg = expand_with_fallback(&format!("${{log.init_kv_failed}}{}", e_str));
            log_msg(&writer, "error", msg).await;
            return Ok(());
        }
    };

    // 自己在分配的 UDS 上起 HTTP 服务（仅 UDS）
    let _ = tokio::fs::remove_file(&http_sock).await;
    let uds = match tokio::net::UnixListener::bind(&http_sock) {
        Ok(u) => u,
        Err(e) => {
            let e_str = e.to_string();
            let msg = expand_with_fallback(&format!("${{log.bind_prefix}}{http_sock}${{log.bind_failed}}{}", e_str));
            log_msg(&writer, "error", msg).await;
            return Ok(());
        }
    };
    let msg = expand_with_fallback(&format!("${{log.http_listen}}unix:{}", http_sock));
    log_msg(&writer, "info", msg).await;

    let app = axum::Router::new()
        .fallback(axum::routing::any(handler))
        .layer(axum::extract::Extension(auth));
    let serve_writer = writer.clone();
    let serve_task = tokio::spawn(async move {
        loop {
            let (stream, _) = match uds.accept().await {
                Ok(v) => v,
                Err(e) => {
                    let e_str = e.to_string();
                    let msg = expand_with_fallback(&format!("${{log.accept_failed}}{}", e_str));
                    log_msg(&serve_writer, "error", msg).await;
                    break;
                }
            };
            let io = hyper_util::rt::TokioIo::new(stream);
            let app = app.clone();
            let conn_writer = serve_writer.clone();
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req| {
                    let app = app.clone();
                    async move { app.oneshot(req).await }
                });
                if let Err(e) = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new())
                    .serve_connection_with_upgrades(io, svc)
                    .await
                {
                    let e_str = e.to_string();
                    let msg = expand_with_fallback(&format!("${{log.conn_error}}{}", e_str));
                    log_msg(&conn_writer, "error", msg).await;
                }
            });
        }
    });

    // 通知框架：已绑定可用
    let ready = json!({
        "type": "http_ready",
        "id": PLUGIN_ID,
        "sock": http_sock,
        "capabilities": ["http"],
    });
    send_frame(&writer, &ready).await;
    let msg = expand_with_fallback("${log.http_ready_sent}");
    log_msg(&writer, "info", msg).await;

    // 控制连接保持：框架断线则退出
    while let Some(Ok(_)) = source.next().await {}
    serve_task.abort();
    let _ = tokio::fs::remove_file(&http_sock).await;
    Ok(())
}

/// 解析 `Authorization: Basic base64(user:pass)`。
fn basic_credentials(headers: &axum::http::HeaderMap) -> Option<(String, String)> {
    let v = headers.get(axum::http::header::AUTHORIZATION)?.to_str().ok()?;
    let b64 = v
        .get(..6)
        .filter(|p| p.eq_ignore_ascii_case("Basic "))
        .and_then(|_| v.get(6..))?
        .trim();
    let text = String::from_utf8(STANDARD.decode(b64).ok()?).ok()?;
    let (user, pass) = text.split_once(':')?;
    Some((user.to_string(), pass.to_string()))
}

fn unauthorized() -> axum::response::Response<String> {
    let mut resp = axum::response::Response::new("Unauthorized".to_string());
    *resp.status_mut() = axum::http::StatusCode::UNAUTHORIZED;
    resp.headers_mut().insert(
        axum::http::header::WWW_AUTHENTICATE,
        axum::http::HeaderValue::from_static("Basic realm=\"MLBot\", charset=\"UTF-8\""),
    );
    resp
}

/// 根路由 handler：先过 HTTP Basic，通过才回那条唯一的文本。
async fn handler(
    axum::extract::Extension(auth): axum::extract::Extension<Arc<Auth>>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response<String> {
    let Some((user, pass)) = basic_credentials(&headers) else {
        return unauthorized();
    };
    // bcrypt verify 是 CPU 密集的同步计算，丢到 blocking 线程池，不卡 tokio worker。
    let ok = tokio::task::spawn_blocking(move || {
        user == auth.user && bcrypt::verify(pass.as_bytes(), &auth.hash).unwrap_or(false)
    })
    .await
    .unwrap_or(false);
    if ok {
        axum::response::Response::new(BODY.to_string())
    } else {
        unauthorized()
    }
}
