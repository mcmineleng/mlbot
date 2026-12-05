//! OneBot v12 应用端。两种身份（由 [[connect.adapter]].type 决定）：
//!   * type = "server" —— 反向 WS：mlbot 作为 WS **服务端**监听，适配器(实现端)主动连入。
//!     同一监听入口可被多个适配器同时连接，连接身份由握手 meta::connect 的 impl/version 判定。
//!   * type = "client" —— 正向 WS：mlbot 作为 OneBot **客户端**主动连到适配器(实现端)。
//! 协议结构用现成库 walle-core 的 Event/Action/Resp 类型序列化（不手写报文结构）；
//! 传输层用 tokio-tungstenite：反向自行监听(兼容 tcp/unix/fd)，正向自行 dial。
//!
//! 握手：适配器连入/连上后首帧发 OB12 `meta::connect`（params 含 impl/version），此处回 OK。
//! 事件：适配器 -> 这里 -> bus.broadcast_event（EventDeliver），dispatch 处理 /id /help。
//! 动作：插件 Action / 内置指令 -> bus.emit_action -> 这里以 OB12 action 帧发给适配器。

use std::sync::atomic::{AtomicI64, Ordering};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{client_async, connect_async};
use walle_core::event::Event;

use crate::bus::Bus;
use crate::config::{AdapterRole, AdapterSpec, Endpoint};
use crate::proto::{ActionCall, ActionResponse, Envelope, EventDeliver};

static SEQ: AtomicI64 = AtomicI64::new(0);
fn next_echo() -> String {
    format!("mlb{}", SEQ.fetch_add(1, Ordering::Relaxed))
}

/// 按适配器规格分发：server 走反向监听，client 走正向连接。
pub async fn run_adapter(bus: Bus, spec: &AdapterSpec) -> anyhow::Result<()> {
    match spec.role {
        AdapterRole::Server => run_reverse_ws(bus, spec).await,
        AdapterRole::Client => run_forward_ws(bus, spec).await,
    }
}

pub async fn run_reverse_ws(bus: Bus, spec: &AdapterSpec) -> anyhow::Result<()> {
    let se = &spec.ep;
    let token = spec.token.clone();
    match &se.ep {
        Endpoint::Tcp { host, port } => {
            let l = TcpListener::bind((host.as_str(), *port)).await?;
            tracing::info!("OneBot v12 反向 WS 监听 {}", spec.uri_full);
            accept_loop(l, bus, spec.uri_full.clone(), token).await?;
        }
        #[cfg(unix)]
        Endpoint::Fd { fd } => {
            use std::os::unix::io::FromRawFd;
            let std_l = unsafe { std::net::TcpListener::from_raw_fd(*fd) };
            std_l.set_nonblocking(true)?;
            let l = TcpListener::from_std(std_l)?;
            tracing::info!("OneBot v12 反向 WS 监听 {}", spec.uri_full);
            accept_loop(l, bus, spec.uri_full.clone(), token).await?;
        }
        Endpoint::Unix { path } => {
            #[cfg(unix)]
            {
                if std::path::Path::new(path).exists() {
                    let _ = std::fs::remove_file(path);
                }
                let l = UnixListener::bind(path)?;
                tracing::info!("OneBot v12 反向 WS 监听 {}", spec.uri_full);
                accept_unix_loop(l, bus, spec.uri_full.clone(), token).await?;
            }
            #[cfg(windows)]
            {
                let _ = path;
                anyhow::bail!("Windows 下 OneBot v12 反向 WS 暂仅支持 TCP；具名 UDS 待接入");
            }
        }
        #[cfg(windows)]
        Endpoint::Fd { .. } => unreachable!("fd 端点在 Windows 编译期已移除"),
    }
    Ok(())
}

/// 正向 WS：mlbot 作为客户端主动连到适配器。tcp 直接 connect_async；
/// unix 先连 UnixStream 再 client_async；fd 仅 Unix，从继承 fd 造 UnixStream。
pub async fn run_forward_ws(bus: Bus, spec: &AdapterSpec) -> anyhow::Result<()> {
    let se = &spec.ep;
    let url = ws_url_for_display(se);
    match &se.ep {
        Endpoint::Tcp { host, port } => {
            let endpoint = format!("ws://{}:{}", host, port);
            tracing::info!("OneBot v12 正向 WS 连接 {}", spec.uri_full);
            let req = ws_request(&endpoint, spec.token.as_deref())?;
            let (ws, _) = connect_async(req).await
                .map_err(|e| anyhow::anyhow!("正向 WS 连接 {} 失败: {}", endpoint, e))?;
            conn_loop(ws, bus, url).await;
        }
        #[cfg(unix)]
        Endpoint::Unix { path } => {
            let stream = UnixStream::connect(path).await
                .map_err(|e| anyhow::anyhow!("正向 WS 连接 UDS {} 失败: {}", path, e))?;
            let req = ws_request("ws://localhost/", spec.token.as_deref())?;
            let (ws, _) = client_async(req, stream).await
                .map_err(|e| anyhow::anyhow!("正向 WS UDS 握手失败: {}", e))?;
            tracing::info!("OneBot v12 正向 WS 连接 {}", spec.uri_full);
            conn_loop(ws, bus, url).await;
        }
        #[cfg(unix)]
        Endpoint::Fd { fd } => {
            use std::os::unix::io::FromRawFd;
            let std_stream = unsafe { std::os::unix::net::UnixStream::from_raw_fd(*fd) };
            std_stream.set_nonblocking(true)?;
            let stream = UnixStream::from_std(std_stream)?;
            let req = ws_request("ws://localhost/", spec.token.as_deref())?;
            let (ws, _) = client_async(req, stream).await
                .map_err(|e| anyhow::anyhow!("正向 WS fd 握手失败: {}", e))?;
            tracing::info!("OneBot v12 正向 WS 连接 fd:{} ({})", fd, spec.uri_full);
            conn_loop(ws, bus, url).await;
        }
        #[cfg(windows)]
        Endpoint::Fd { .. } => unreachable!("fd 端点在 Windows 编译期已移除"),
        #[cfg(windows)]
        Endpoint::Unix { .. } => anyhow::bail!("Windows 下 OneBot v12 正向 WS 暂仅支持 TCP；具名 UDS 待接入"),
    }
    Ok(())
}

/// 构造带 Authorization 头的握手请求（正向 WS 用）。token 为空则不带头。
fn ws_request(
    url: &str,
    token: Option<&str>,
) -> anyhow::Result<tokio_tungstenite::tungstenite::handshake::client::Request> {
    use tokio_tungstenite::tungstenite::handshake::client::Request;
    let mut req = Request::builder().uri(url);
    if let Some(t) = token {
        req = req.header("Authorization", format!("Bearer {}", t));
    }
    req.body(()).map_err(|e| anyhow::anyhow!("构造 WS 握手请求失败: {}", e))
}

/// 校验反向 WS 对端带来的 token：从握手请求头取 Authorization，与配置比对。
/// 配置未设 token 时一律放行；设了则要求 `Bearer <token>` 完全匹配。
fn verify_token(req: &tokio_tungstenite::tungstenite::handshake::server::Request, token: Option<&str>) -> bool {
    let Some(expect) = token else { return true; };
    req.headers()
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(|got| got == expect)
        .unwrap_or(false)
}

/// 展示用 ws url（连接身份日志）。
fn ws_url_for_display(se: &crate::config::SchemeEndpoint) -> String {
    match &se.ep {
        Endpoint::Tcp { host, port } => format!("ws://{}:{}", host, port),
        Endpoint::Unix { path } => format!("ws://unix:{}", path),
        #[cfg(unix)]
        Endpoint::Fd { fd } => format!("ws://unix:fd:{}", fd),
    }
}

async fn accept_loop(l: TcpListener, bus: Bus, label: String, token: Option<String>) -> anyhow::Result<()> {
    loop {
        let (sock, peer) = l.accept().await?;
        let _ = sock.set_nodelay(true);
        let bus = bus.clone();
        let label = label.clone();
        let token = token.clone();
        tokio::spawn(async move {
            let token_ref = token.clone();
            let ws = tokio_tungstenite::accept_hdr_async(sock, move |req: &tokio_tungstenite::tungstenite::handshake::server::Request| {
                use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Response};
                if verify_token(req, token_ref.as_deref()) {
                    Ok(Response::new(None))
                } else {
                    Err(Response::builder().status(401).body(None).unwrap_or_else(|_| ErrorResponse::new(None)))
                }
            }).await;
            let ws = match ws {
                Ok(w) => w,
                Err(e) => {
                    tracing::warn!("适配器 WS 握手失败 {} ({}): {}", peer, label, e);
                    return;
                }
            };
            tracing::info!("适配器已连入: {} ({})", peer, label);
            conn_loop(ws, bus, label).await;
        });
    }
}

#[cfg(unix)]
async fn accept_unix_loop(l: UnixListener, bus: Bus, label: String, token: Option<String>) -> anyhow::Result<()> {
    loop {
        let (sock, _) = l.accept().await?;
        let bus = bus.clone();
        let label = label.clone();
        let token = token.clone();
        tokio::spawn(async move {
            let token_ref = token.clone();
            let ws = tokio_tungstenite::accept_hdr_async(sock, move |req: &tokio_tungstenite::tungstenite::handshake::server::Request| {
                use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Response};
                if verify_token(req, token_ref.as_deref()) {
                    Ok(Response::new(None))
                } else {
                    Err(Response::builder().status(401).body(None).unwrap_or_else(|_| ErrorResponse::new(None)))
                }
            }).await;
            let ws = match ws {
                Ok(w) => w,
                Err(e) => {
                    tracing::warn!("适配器 UDS WS 握手失败 ({}): {}", label, e);
                    return;
                }
            };
            tracing::info!("适配器已连入（UDS） ({})", label);
            conn_loop(ws, bus, label).await;
        });
    }
}

async fn conn_loop<S>(ws: S, bus: Bus, label: String)
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + futures_util::Sink<Message>
        + Send
        + 'static,
    <S as futures_util::Sink<Message>>::Error: std::fmt::Display,
{
    let (sink, mut stream) = ws.split();
    // 单写者：只有 writer 任务持有 sink；reader 需要发帧时经 out 通道转交给 writer。
    // 插件 Action 走 action 通道（bus 期望 (echo, params) 元组），writer 合并两路。
    let (out_tx, mut out_rx) = mpsc::channel::<String>(64);
    let (act_tx, mut act_rx) = mpsc::channel::<(String, Value)>(64);
    bus.set_action_sender(act_tx).await;

    let mut writer = sink;
    let writer_task = async move {
        loop {
            let text = tokio::select! {
                o = out_rx.recv() => match o { Some(s) => s, None => break },
                a = act_rx.recv() => match a {
                    Some((echo, val)) => {
                        let mut m = val.as_object().cloned().unwrap_or_default();
                        m.insert("echo".into(), json!(echo));
                        json!(m).to_string()
                    }
                    None => break,
                },
            };
            if writer.send(Message::Text(text)).await.is_err() {
                break;
            }
        }
    };

    let bus_c = bus.clone();
    let reader_task = async move {
        while let Some(item) = stream.next().await {
            let msg = match item {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!("适配器连接读错误: {}", e);
                    break;
                }
            };
            let text = match msg {
                Message::Text(t) => t.to_string(),
                Message::Close(_) => break,
                _ => continue,
            };
            let v: Value = match serde_json::from_str(&text) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let out_tx_c = out_tx.clone();
            let label_c = label.clone();
            handle_frame(&bus_c, out_tx_c, &v, &label_c).await;
        }
    };

    tokio::select! {
        _ = reader_task => {}
        _ = writer_task => {}
    }
    tracing::info!("适配器连接断开");
}


async fn handle_frame(bus: &Bus, out_tx: mpsc::Sender<String>, v: &Value, label: &str) {
    let send_json = |j: Value, tx: mpsc::Sender<String>| async move {
        let _ = tx.send(j.to_string()).await;
    };
    // meta::connect 握手：识别适配器身份（impl/version/platform）并回一个 ok
    if v.get("meta").and_then(|m| m.get("impl")).is_some() || v.pointer("/meta/impl").is_some() {
        let meta = v.get("meta").cloned().unwrap_or(Value::Null);
        let imp = meta.get("impl").and_then(|x| x.as_str()).unwrap_or("?");
        let ver = meta.get("version").and_then(|x| x.as_str()).unwrap_or("?");
        tracing::info!("适配器握手身份 impl={} version={} @ {}", imp, ver, label);
        let echo = v.get("echo").cloned().unwrap_or(json!(next_echo()));
        let resp = json!({
            "status": "ok", "retcode": 0, "data": {}, "echo": echo
        });
        send_json(resp, out_tx).await;
        return;
    }
    // action 响应：按 echo 回收
    if let Some(echo) = v.get("echo").and_then(|e| e.as_str()) {
        if v.get("status").is_some() && v.get("type").is_none() && v.get("detail_type").is_none() {
            bus.fulfill(
                echo,
                Envelope::ActionResponse(ActionResponse {
                    r#type: "action_response".into(),
                    id: echo.to_string(),
                    ok: v.get("retcode").and_then(|r| r.as_i64()).unwrap_or(-1) == 0,
                    data: v.get("data").cloned().unwrap_or(Value::Null),
                }),
            );
            return;
        }
    }
    // 事件：用 walle-core 类型校验/归一化后投递总线
    let platform = v
        .pointer("/detail/platform")
        .and_then(|p| p.as_str())
        .unwrap_or("onebot")
        .to_string();
    let payload = match serde_json::from_value::<Event>(v.clone()) {
        Ok(ev) => serde_json::to_value(ev).unwrap_or(v.clone()),
        Err(_) => v.clone(),
    };
    let id = v
        .get("id")
        .and_then(|s| s.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(next_echo);
    bus.broadcast_event(EventDeliver {
        r#type: "event".into(),
        id: Some(id),
        platform,
        payload,
    })
    .await;
}

/// 插件发来的 ActionCall -> OB12 action 帧（id 作为 echo 回收）。
pub fn build_action(call: &ActionCall) -> (String, Value) {
    let mut params = call.params.as_object().cloned().unwrap_or_default();
    if !params.contains_key("detail_type") {
        params.insert("detail_type".into(), json!("private"));
    }
    params.insert("message".into(), params.get("message").cloned().unwrap_or(json!([])));
    let echo = call.id.clone();
    (echo, json!({ "action": call.action, "params": Value::Object(params) }))
}
