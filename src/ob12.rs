//! OneBot v12 应用端：mlbot 作为 WS **服务端**（反向 WS），适配器作为实现端主动连入。
//! 协议结构用现成库 walle-core 的 Event/Action/Resp 类型序列化（不手写报文结构）；
//! 传输层用 tokio-tungstenite —— walle-core 自带的反向 WS 服务端只支持 TCP 监听，
//! 而我们需要兼容 tcp / unix / fd 三种 connect.adapter.uri 写法，故传输自行监听。
//!
//! 握手：适配器连入后首帧发 OB12 `meta::connect`（params 含 impl/version），此处回 OK。
//! 事件：适配器 -> 这里 -> bus.broadcast_event（EventDeliver），dispatch 处理 /id /help。
//! 动作：插件 Action / 内置指令 -> bus.emit_action -> 这里以 OB12 action 帧发给适配器。

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use walle_core::event::Event;

use crate::bus::Bus;
use crate::config::{Endpoint, SchemeEndpoint};
use crate::proto::{ActionCall, ActionResponse, Envelope, EventDeliver};

static SEQ: AtomicI64 = AtomicI64::new(0);
fn next_echo() -> String {
    format!("mlb{}", SEQ.fetch_add(1, Ordering::Relaxed))
}

pub async fn run_reverse_ws(bus: Bus, se: &SchemeEndpoint) -> anyhow::Result<()> {
    match &se.ep {
        Endpoint::Tcp { host, port } => {
            let l = TcpListener::bind((host.as_str(), *port)).await?;
            tracing::info!("OneBot v12 反向 WS 监听 tcp://{}:{}", host, port);
            accept_loop(l, bus).await?;
        }
        #[cfg(unix)]
        Endpoint::Fd { fd } => {
            use std::os::unix::io::FromRawFd;
            let std_l = unsafe { std::net::TcpListener::from_raw_fd(*fd) };
            std_l.set_nonblocking(true)?;
            let l = TcpListener::from_std(std_l)?;
            tracing::info!("OneBot v12 反向 WS 监听 fd:{}", fd);
            accept_loop(l, bus).await?;
        }
        Endpoint::Unix { path } => {
            #[cfg(unix)]
            {
                if std::path::Path::new(path).exists() {
                    let _ = std::fs::remove_file(path);
                }
                let l = UnixListener::bind(path)?;
                tracing::info!("OneBot v12 反向 WS 监听 unix:{}", path);
                accept_unix_loop(l, bus).await?;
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

async fn accept_loop(l: TcpListener, bus: Bus) -> anyhow::Result<()> {
    loop {
        let (sock, peer) = l.accept().await?;
        let _ = sock.set_nodelay(true);
        let bus = bus.clone();
        tokio::spawn(async move {
            let ws = match tokio_tungstenite::accept_async(sock).await {
                Ok(w) => w,
                Err(e) => {
                    tracing::warn!("适配器 WS 握手失败 {}: {}", peer, e);
                    return;
                }
            };
            tracing::info!("适配器已连入: {}", peer);
            conn_loop(ws, bus).await;
        });
    }
}

#[cfg(unix)]
async fn accept_unix_loop(l: UnixListener, bus: Bus) -> anyhow::Result<()> {
    loop {
        let (sock, _) = l.accept().await?;
        let bus = bus.clone();
        tokio::spawn(async move {
            let ws = match tokio_tungstenite::accept_async(sock).await {
                Ok(w) => w,
                Err(e) => {
                    tracing::warn!("适配器 UDS WS 握手失败: {}", e);
                    return;
                }
            };
            tracing::info!("适配器已连入（UDS）");
            conn_loop(ws, bus).await;
        });
    }
}

type WsSink = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    Message,
>;

async fn conn_loop(
    ws: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    bus: Bus,
) {
    let (mut sink, mut stream) = ws.split();
    // 注册一个临时 action 发送端：插件 Action 通过 mpsc 到达这里写出
    let (tx, mut rx) = mpsc::channel::<(String, Value)>(64);
    let action_bus = bus.clone();
    register_action_sender(&action_bus, tx);

    let writer = async {
        while let Some((echo, val)) = rx.recv().await {
            let mut m = val.as_object().cloned().unwrap_or_default();
            m.insert("echo".into(), json!(echo));
            if sink.send(Message::Text(json!(m).to_string())).await.is_err() {
                break;
            }
        }
    };

    let reader = async {
        while let Some(Ok(msg)) = stream.next().await {
            let text = match msg {
                Message::Text(t) => t.to_string(),
                Message::Close(_) => break,
                _ => continue,
            };
            let v: Value = match serde_json::from_str(&text) {
                Ok(v) => v,
                Err(_) => continue,
            };
            handle_frame(&bus, &mut sink, &v).await;
        }
    };

    tokio::select! {
        _ = reader => {}
        _ = writer => {}
    }
    tracing::info!("适配器连接断开");
}

async fn handle_frame<S>(bus: &Bus, sink: &mut S, v: &Value)
where
    S: SinkExt<Message> + Unpin,
{
    // meta::connect 握手：回一个 ok
    if v.get("meta").and_then(|m| m.get("impl")).is_some() || v.pointer("/meta/impl").is_some() {
        let echo = v.get("echo").cloned().unwrap_or(json!(next_echo()));
        let resp = json!({
            "status": "ok", "retcode": 0, "data": {}, "echo": echo
        });
        let _ = sink.send(Message::Text(resp.to_string())).await;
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

/// 把适配器发送端塞进 bus 的共享位，供 emit_action 使用。
fn register_action_sender(bus: &Bus, tx: mpsc::Sender<(String, Value)>) {
    bus.set_action_sender(tx).await;
}

/// 插件发来的 ActionCall -> OB12 action 帧（id 作为 echo 回收）。
pub fn build_action(call: &ActionCall) -> (String, Value) {
    let mut params = call.params.as_object().cloned().unwrap_or_default();
    if !params.contains_key("detail_type") {
        params.insert("detail_type".into(), json!("private"));
    }
    params.insert("message".into(), params.get("message").cloned().unwrap_or(json!([])));
    let mut m = HashMap::new();
    m.insert("action", json!(call.action));
    m.insert("params", Value::Object(params));
    let echo = call.id.clone();
    (echo, Value::Object(m.into_iter().collect()))
}
