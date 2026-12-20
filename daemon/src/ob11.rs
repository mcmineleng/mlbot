//! OneBot v11（OB11）应用端。两种身份（由 [[connect.adapter]].type 决定）：
//!   server = 反向 WS：我们监听，适配器实现端连进来；同一入口可被多个实现端同时连接。
//!   client = 正向 WS：我们作为 OB 客户端主动连到实现端。
//!
//! 适配器是纯配置驱动的传输层，与插件进程完全解耦：端口/UDS/FD 能连上、token 校验通过即可用，
//! 不要求某个插件进程来充当适配器。插件侧能力位 adapter:<platform> 只是可选的路由标记。
//!
//! 传输：TCP / Unix socket / FD（FD 仅 unix，Windows 编译期剥离），应用层一律 WebSocket。
//! uri 顺序固定为先应用层再连接层：ws://host:port、ws://unix:/path、ws://unix:fd:N。
//!
//! 鉴权（OB11 标准）：反向校验对端携带的 token（Authorization: Bearer <token> 头，
//! 或 ?access_token=<token> 查询参数）；正向连接时把 token 同时以这两种方式带上。
//! 未配置 token 时一律放行 / 不携带。
//!
//! 事件：OB11 消息事件顶层带 post_type=message、message_type、user_id、group_id、message。
//! 无 OB12 的 meta::connect 握手帧；lifecycle meta_event 只记日志不回包。
//! 动作：send_msg（message_type + user_id/group_id + message），echo 用于回收响应。

use crate::log;
use std::sync::Arc;

use anyhow::bail;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, Request};

use crate::bus::Bus;
use crate::config::{AdapterSpec, Endpoint};
use crate::proto::{ActionCall, Envelope};

pub async fn run_adapter(bus: Arc<Bus>, spec: &AdapterSpec) -> anyhow::Result<()> {
    match spec.role {
        crate::config::AdapterRole::Server => run_reverse_ws(bus, spec).await,
        crate::config::AdapterRole::Client => run_forward_ws(bus, spec).await,
    }
}

// ---------------- 反向 WS（server）：我们监听 ----------------

async fn run_reverse_ws(bus: Arc<Bus>, spec: &AdapterSpec) -> anyhow::Result<()> {
    match &spec.ep.ep {
        Endpoint::Tcp { host, port, .. } => {
            let addr = format!("{host}:{port}");
            let l = tokio::net::TcpListener::bind(&addr).await?;
            log::emit(log::Ev::ReverseListen {
                uri: spec.uri_full.clone(),
            });
            accept_loop(bus, spec, l, "tcp").await
        }
        #[cfg(unix)]
        Endpoint::Unix { path } => {
            let l = tokio::net::UnixListener::bind(path)?;
            log::emit(log::Ev::ReverseListen {
                uri: spec.uri_full.clone(),
            });
            accept_unix_loop(bus, spec, l).await
        }
        #[cfg(unix)]
        Endpoint::Fd { fd } => {
            let stdl = fd_listen(*fd)?;
            let l = tokio::net::UnixListener::from_std(stdl)?;
            log::emit(log::Ev::ReverseListenFd {
                fd: *fd,
                uri: spec.uri_full.clone(),
            });
            accept_unix_loop(bus, spec, l).await
        }
        #[cfg(not(unix))]
        Endpoint::Unix { .. } | Endpoint::Fd { .. } => {
            bail!("Windows 下 OneBot v11 反向 WS 暂仅支持 TCP；具名 UDS 待接入")
        }
    }
}

async fn accept_loop(
    bus: Arc<Bus>,
    spec: &AdapterSpec,
    l: tokio::net::TcpListener,
    _kind: &str,
) -> anyhow::Result<()> {
    loop {
        let (stream, peer) = l.accept().await?;
        let _ = stream.set_nodelay(true);
        let bus = bus.clone();
        let spec = spec.clone();
        let token = spec.token.clone();
        log::emit(log::Ev::AdapterConnected {
            connected: spec.uri_full.clone(),
            mode: "server".into(),
            temp_address: peer.to_string(),
        });
        tokio::spawn(async move {
            let accept =
                tokio_tungstenite::accept_hdr_async(stream, move |req: &Request<()>, resp| {
                    if let Err(msg) = verify_token(req, &token) {
                        log::emit(log::Ev::AdapterAuthFailed {
                            peer: peer.to_string(),
                            reason: msg.clone(),
                        });
                        return Err(tokio_tungstenite::tungstenite::http::Response::builder()
                            .status(401)
                            .body(Some(format!("{msg}\n")))
                            .unwrap());
                    }
                    log::emit(log::Ev::AdapterHandshakeOk {
                        peer: peer.to_string(),
                    });
                    Ok(resp)
                })
                .await;
            match accept {
                Ok(ws) => {
                    if let Err(e) = conn_loop(bus, ws, spec.id.clone(), spec.uri_full.clone()).await
                    {
                        log::emit(log::Ev::AdapterConnEnd {
                            reason: e.to_string(),
                        });
                    }
                }
                Err(e) => log::emit(log::Ev::AdapterHandshakeFailed {
                    peer: peer.to_string(),
                    reason: e.to_string(),
                }),
            }
        });
    }
}

#[cfg(unix)]
async fn accept_unix_loop(
    bus: Arc<Bus>,
    spec: &AdapterSpec,
    l: tokio::net::UnixListener,
) -> anyhow::Result<()> {
    loop {
        let (stream, _peer) = l.accept().await?;
        let bus = bus.clone();
        let spec = spec.clone();
        let token = spec.token.clone();
        log::emit(log::Ev::AdapterConnectedUds {
            uri: spec.uri_full.clone(),
        });
        tokio::spawn(async move {
            let accept =
                tokio_tungstenite::accept_hdr_async(stream, move |req: &Request<()>, resp| {
                    if let Err(msg) = verify_token(req, &token) {
                        log::emit(log::Ev::AdapterAuthFailedUds {
                            reason: msg.clone(),
                        });
                        return Err(tokio_tungstenite::tungstenite::http::Response::builder()
                            .status(401)
                            .body(Some(format!("{msg}\n")))
                            .unwrap());
                    }
                    log::emit(log::Ev::AdapterHandshakeOkUds);
                    Ok(resp)
                })
                .await;
            match accept {
                Ok(ws) => {
                    if let Err(e) = conn_loop(bus, ws, spec.id.clone(), spec.uri_full.clone()).await
                    {
                        log::emit(log::Ev::AdapterConnEnd {
                            reason: e.to_string(),
                        });
                    }
                }
                Err(e) => log::emit(log::Ev::AdapterHandshakeFailed {
                    peer: "uds".into(),
                    reason: e.to_string(),
                }),
            }
        });
    }
}

#[cfg(unix)]
fn fd_listen(fd: i32) -> anyhow::Result<std::os::unix::net::UnixListener> {
    use std::os::unix::io::FromRawFd;
    // 由父进程/ systemd 传入的已监听 fd；这里 dup 一份避免提前关闭影响调用方
    let raw = unsafe { libc::dup(fd) };
    if raw < 0 {
        bail!("dup fd:{fd} 失败");
    }
    let l = unsafe { std::os::unix::net::UnixListener::from_raw_fd(raw) };
    l.set_nonblocking(true)?;
    Ok(l)
}

#[cfg(unix)]
fn fd_stream(fd: i32) -> anyhow::Result<std::os::unix::net::UnixStream> {
    use std::os::unix::io::FromRawFd;
    let raw = unsafe { libc::dup(fd) };
    if raw < 0 {
        bail!("dup fd:{fd} 失败");
    }
    let s = unsafe { std::os::unix::net::UnixStream::from_raw_fd(raw) };
    s.set_nonblocking(true)?;
    Ok(s)
}

/// OB11 鉴权：token 为空放行；否则要求 Authorization: Bearer <token> 或 ?access_token=<token>。
fn verify_token(req: &Request<()>, token: &Option<String>) -> Result<(), String> {
    let token = match token.as_deref() {
        Some(t) if !t.is_empty() => t,
        _ => return Ok(()),
    };
    let ok_header = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(|s| s.trim() == token)
        .unwrap_or(false);
    if ok_header {
        return Ok(());
    }
    let ok_query = req.uri().query().and_then(|q| {
        q.split('&').find_map(|kv| {
            let (k, v) = kv.split_once('=')?;
            if k == "access_token" && v == token {
                Some(())
            } else {
                None
            }
        })
    });
    if ok_query.is_some() {
        return Ok(());
    }
    Err("token 校验失败".into())
}

// ---------------- 正向 WS（client）：我们主动连 ----------------

async fn run_forward_ws(bus: Arc<Bus>, spec: &AdapterSpec) -> anyhow::Result<()> {
    // 构造带 token 的握手请求（OB11：Authorization 头 + access_token 查询参数）
    let token = spec.token.clone();
    let build_req = |url: String| -> anyhow::Result<Request<()>> {
        let mut req = url.clone().into_client_request()?;
        if let Some(t) = token.as_deref().filter(|s| !s.is_empty()) {
            if let Ok(v) = HeaderValue::from_str(&format!("Bearer {t}")) {
                req.headers_mut().insert("authorization", v);
            }
            let mut uri = req.uri().clone();
            let q = format!("access_token={t}");
            let new_uri = match uri.query() {
                Some(old) if !old.is_empty() => format!("{old}&{q}"),
                _ => q,
            };
            if let Ok(new_uri) = new_uri.parse() {
                uri = new_uri;
            }
            let (mut parts, body) = req.into_parts();
            parts.uri = uri;
            req = Request::from_parts(parts, body);
        }
        Ok(req)
    };

    loop {
        // 每个传输分支自行完成握手并进入 conn_loop，避免不同 ws 类型在 match 中汇合
        let res = match &spec.ep.ep {
            Endpoint::Tcp { host, port, path } => {
                let path = path.as_deref().unwrap_or("");
                let url = format!("ws://{host}:{port}{path}");
                log::emit(log::Ev::ForwardConnect {
                    uri: spec.uri_full.clone(),
                });
                let req = build_req(url)?;
                match tokio_tungstenite::connect_async(req).await {
                    Ok((ws, _)) => {
                        conn_loop(bus.clone(), ws, spec.id.clone(), spec.uri_full.clone()).await
                    }
                    Err(e) => Err(e.into()),
                }
            }
            #[cfg(unix)]
            Endpoint::Unix { path } => {
                log::emit(log::Ev::ForwardConnect {
                    uri: spec.uri_full.clone(),
                });
                let path = path.clone();
                let req = build_req("ws://localhost/".into())?;
                let s = UnixStream::connect(&path).await?;
                match tokio_tungstenite::client_async(req, s).await {
                    Ok((ws, _)) => {
                        conn_loop(bus.clone(), ws, spec.id.clone(), spec.uri_full.clone()).await
                    }
                    Err(e) => Err(e.into()),
                }
            }
            #[cfg(unix)]
            Endpoint::Fd { fd } => {
                log::emit(log::Ev::ForwardConnectFd {
                    fd: *fd,
                    uri: spec.uri_full.clone(),
                });
                let stds = fd_stream(*fd)?;
                let s = UnixStream::from_std(stds)?;
                let req = build_req("ws://localhost/".into())?;
                match tokio_tungstenite::client_async(req, s).await {
                    Ok((ws, _)) => {
                        conn_loop(bus.clone(), ws, spec.id.clone(), spec.uri_full.clone()).await
                    }
                    Err(e) => Err(e.into()),
                }
            }
            #[cfg(not(unix))]
            Endpoint::Unix { .. } | Endpoint::Fd { .. } => {
                bail!("Windows 下 OneBot v11 正向 WS 暂仅支持 TCP；具名 UDS 待接入")
            }
        };

        if let Err(e) = res {
            log::emit(log::Ev::ForwardConnEnd {
                reason: e.to_string(),
            });
        }
        log::emit(log::Ev::ReconnectLater {
            uri: spec.uri_full.clone(),
        });
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

// ---------------- 单条连接：单写者模型 ----------------

type WsErr = tokio_tungstenite::tungstenite::Error;

/// 单条 OB11 适配器连接的收发循环（仅服务 [[connect.adapter]] 配置驱动的适配器端点）。
/// 插件消费事件由 server.rs 的统一根端点（type="onebot:v11"）处理，不走这里。
/// adapter_id 注入到入站帧顶层，并把适配器来的每一帧聚合广播给 /onebot/v11 订阅插件；
/// uri_label 仅用于日志标识来源。
async fn conn_loop<S>(
    bus: Arc<Bus>,
    ws: S,
    adapter_id: String,
    uri_label: String,
) -> anyhow::Result<()>
where
    S: futures_util::Stream<Item = Result<tokio_tungstenite::tungstenite::Message, WsErr>>
        + futures_util::Sink<tokio_tungstenite::tungstenite::Message, Error = WsErr>
        + Unpin
        + Send
        + 'static,
    <S as futures_util::Sink<tokio_tungstenite::tungstenite::Message>>::Error: std::fmt::Display,
{
    let (mut sink, mut stream) = ws.split();
    let (act_tx, mut act_rx) = mpsc::channel::<(String, Value)>(128);

    // 注册本连接的 action 发送端，供 bus.emit_action 直达
    bus.set_action_sender(act_tx).await;

    // writer 独占 sink：合并「事件转发 / 主动推送」与「插件 action」两路
    let writer = tokio::spawn(async move {
        loop {
            tokio::select! {
                a = act_rx.recv() => match a {
                    Some((_echo, frame)) => {
                        if sink.send(tokio_tungstenite::tungstenite::Message::Text(frame.to_string())).await.is_err() { break; }
                    }
                    None => break,
                },
            }
        }
    });

    let bus_r = bus.clone();
    let reader = tokio::spawn(async move {
        while let Some(item) = stream.next().await {
            match item {
                Ok(tokio_tungstenite::tungstenite::Message::Text(t)) => {
                    // 适配器来的每一帧（事件/动作响应/meta）都注入 adapter_id 后，
                    // 聚合广播给统一根端点上的所有订阅插件。
                    if let Ok(mut fwd) = serde_json::from_str::<Value>(&t) {
                        if let Value::Object(ref mut m) = fwd {
                            m.insert("adapter_id".into(), Value::String(adapter_id.clone()));
                        }
                        bus_r.broadcast_ob11(&fwd);
                    }
                    handle_frame(&bus_r, &adapter_id, &t).await;
                }
                Ok(tokio_tungstenite::tungstenite::Message::Close(c)) => {
                    let code = c.as_ref().map(|f| f.code.into()).unwrap_or(1000);
                    log::emit(log::Ev::AdapterClosed {
                        code,
                        uri: uri_label.clone(),
                    });
                    break;
                }
                Err(e) => {
                    log::emit(log::Ev::WsReadError {
                        reason: e.to_string(),
                    });
                    break;
                }
                _ => {}
            }
        }
    });

    let _ = reader.await;
    writer.abort();
    Ok(())
}

/// 处理一帧：动作响应（echo 回收）| 事件（post_type）| meta_event 生命周期。
/// adapter_id 来自该连接的适配器配置 [[connect.adapter]].id，注入事件顶层。
async fn handle_frame(bus: &Bus, adapter_id: &str, text: &str) {
    let v: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => {
            log::emit(log::Ev::NonJsonFrame {
                text: text.to_string(),
            });
            return;
        }
    };

    // 动作响应：OB11 动作回应带 retcode；echo 用于关联等待中的请求
    if v.get("retcode").is_some() && v.get("post_type").is_none() {
        if let Some(echo) = v.get("echo").and_then(|e| e.as_str()) {
            let ok = v
                .get("retcode")
                .and_then(|r| r.as_i64())
                .map(|r| r == 0)
                .unwrap_or(false);
            let resp = Envelope::ActionResponse(crate::proto::ActionResponse {
                r#type: "action_response".into(),
                id: echo.into(),
                ok,
                data: v
                    .get("data")
                    .cloned()
                    .unwrap_or(Value::Object(Default::default())),
            });
            bus.fulfill(echo, resp);
            return;
        }
        // 无 echo 或未匹配到等待者：仅记日志
        log::emit(log::Ev::ActionRespNoEcho {
            text: text.to_string(),
        });
        return;
    }

    // meta_event：心跳 / 生命周期，只记日志
    if v.get("post_type").and_then(|p| p.as_str()) == Some("meta_event") {
        let met = v
            .get("meta_event_type")
            .and_then(|x| x.as_str())
            .unwrap_or("?");
        let sub = v.get("sub_type").and_then(|x| x.as_str()).unwrap_or("?");
        log::emit(log::Ev::MetaEvent {
            met: met.to_string(),
            sub: sub.to_string(),
        });
        return;
    }

    // 事件：OB11 顶层 post_type = message / notice / request
    // 消息与命令已由 conn_loop 经 bus.broadcast_ob11 走 OB11 聚合链路（含 command 差异化）。
    // 这里只交给 dispatch 执行框架内置指令；event 通道不下发任何通知。
    if let Some(_post) = v.get("post_type").and_then(|p| p.as_str()) {
        let ev = crate::proto::EventDeliver {
            r#type: "event".into(),
            id: Some(uuid()),
            platform: "ob11".into(),
            adapter_id: Some(adapter_id.to_string()),
            payload: v,
        };
        let bus2 = bus.clone();
        let prefix = bus.command_prefix();
        tokio::spawn(async move { crate::dispatch::dispatch(&bus2, &prefix, &ev).await });
        return;
    }

    log::emit(log::Ev::UnrecognizedFrame {
        text: text.to_string(),
    });
}

/// 插件 ActionCall -> OB11 action 帧。id 作为 echo 回收。
pub fn build_action(call: &ActionCall) -> (String, Value) {
    let echo = call.id.clone();
    let (action, params) = to_ob11_action(&call.action, &call.params);
    let frame = json!({ "action": action, "params": params, "echo": echo });
    (echo, frame)
}

/// 把内部动作映射成 OB11 标准动作。
fn to_ob11_action(action: &str, params: &Value) -> (String, Value) {
    match action {
        "send_message" | "send_msg" => {
            let mut pr = params.clone();
            let obj = pr.as_object_mut().unwrap();
            // message_type：group / private
            if !obj.contains_key("message_type") {
                let mt = if obj.contains_key("group_id") && !obj.get("group_id").unwrap().is_null()
                {
                    "group"
                } else {
                    "private"
                };
                obj.insert("message_type".into(), json!(mt));
            }
            // OB11 message 支持段数组或字符串；这里保持原样
            ("send_msg".into(), pr)
        }
        other => (other.into(), params.clone()),
    }
}

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}
