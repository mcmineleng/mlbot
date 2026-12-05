//! WS 转发：复用 http.uri 入口，路径被插件以 ws 能力注册后接管。
//! 浏览器/客户端 <-> mlbot(父) <-> 插件(子)，走万能 socket 的 WsOpen/WsFrame/WsClose，
//! 用唯一 id 关联一条 WS 连接。

use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use base64::Engine as _;

use crate::http::AppState;
use crate::proto::{Envelope, WsClose, WsFrame, WsOpen};

/// 代理一条 WS 连接：客户端帧 -> 插件；插件帧 -> 客户端。
pub async fn proxy_connection(st: AppState, owner: String, path: String, peer: String, mut sock: WebSocket) {
    let id = Envelope::new_id();
    // 插件 -> 主 的 ws 帧经 mpsc 送达；这里用一个简易通道注册到 bus
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Envelope>(64);
    st.bus.bind_ws_conn(id.clone(), tx);
    let _ = st
        .bus
        .send_to(
            &owner,
            Envelope::WsOpen(WsOpen {
                r#type: "ws_open".into(),
                id: id.clone(),
                path,
                peer,
            }),
        )
        .await;

    // 拆成 sink(写)/stream(读)，两个任务各持一半，避免 move 冲突
    let (mut ws_sink, mut ws_stream) = sock.split();

    // 客户端 -> 插件
    let mut send_task = tokio::spawn(async move {
        while let Some(env) = rx.recv().await {
            match env {
                Envelope::WsFrame(f) => {
                    let msg = if let Some(t) = f.text {
                        Message::Text(t)
                    } else if let Some(b) = f.bin_b64.and_then(|s| base64::engine::general_purpose::STANDARD.decode(s).ok()) {
                        Message::Binary(b.into())
                    } else {
                        continue;
                    };
                    if ws_sink.send(msg).await.is_err() {
                        break;
                    }
                }
                Envelope::WsClose(c) => {
                    let _ = ws_sink
                        .send(Message::Close(Some(axum::extract::ws::CloseFrame {
                            code: c.code.unwrap_or(1000).into(),
                            reason: "".into(),
                        })))
                        .await;
                    break;
                }
                _ => {}
            }
        }
    });

    // 插件 -> 客户端
    let bus_up = st.bus.clone();
    let id_down = id.clone();
    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = ws_stream.next().await {
            match msg {
                Message::Text(t) => {
                    let _ = bus_up
                        .send_ws_frame(
                            &owner,
                            &id_down,
                            Envelope::WsFrame(WsFrame {
                                r#type: "ws_frame".into(),
                                id: id_down.clone(),
                                text: Some(t),
                                bin_b64: None,
                            }),
                        )
                        .await;
                }
                Message::Binary(b) => {
                    let _ = bus_up
                        .send_ws_frame(
                            &owner,
                            &id_down,
                            Envelope::WsFrame(WsFrame {
                                r#type: "ws_frame".into(),
                                id: id_down.clone(),
                                text: None,
                                bin_b64: Some(base64::engine::general_purpose::STANDARD.encode(&b)),
                            }),
                        )
                        .await;
                }
                Message::Close(c) => {
                    let _ = bus_up
                        .send_ws_frame(
                            &owner,
                            &id_down,
                            Envelope::WsClose(WsClose {
                                r#type: "ws_close".into(),
                                id: id_down.clone(),
                                code: c.map(|f| u16::from(f.code)),
                            }),
                        )
                        .await;
                    break;
                }
                _ => {}
            }
        }
    });

    tokio::select! {
        _ = &mut send_task => { recv_task.abort(); }
        _ = &mut recv_task => { send_task.abort(); }
    }
    st.bus.unbind_ws_conn(&id);
}
