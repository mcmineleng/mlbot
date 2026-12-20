//! WS 反代：路径被插件以 ws 能力注册后，框架把升级请求原样转给插件自管的 UDS。
//! 客户端 <-> mlbot <-> 插件 UDS，只支持 UDS。

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use tokio::net::UnixStream;
use tokio_tungstenite::client_async;

use crate::log;

/// 代理一条 WS 连接：连插件 UDS 做客户端握手，随后双向转发帧。
pub async fn proxy_uds(sock: String, _path: String, _peer: String, client: WebSocket) {
    let ustream = match UnixStream::connect(&sock).await {
        Ok(s) => s,
        Err(_) => {
            log::emit(log::Ev::WsProxyFailed {
                path: _path,
                reason: "连接插件 UDS 失败".into(),
            });
            return;
        }
    };
    let (upstream, _) = match client_async("http://mlbot", ustream).await {
        Ok(v) => v,
        Err(_) => {
            log::emit(log::Ev::WsProxyFailed {
                path: _path,
                reason: "插件 WS 握手失败".into(),
            });
            return;
        }
    };

    let (mut client_sink, mut client_stream) = client.split();
    let (mut up_sink, mut up_stream) = upstream.split();

    let mut c2u = tokio::spawn(async move {
        while let Some(Ok(msg)) = client_stream.next().await {
            let m = match msg {
                Message::Text(t) => Some(tokio_tungstenite::tungstenite::Message::Text(
                    t.as_str().into(),
                )),
                Message::Binary(b) => {
                    Some(tokio_tungstenite::tungstenite::Message::Binary(b.into()))
                }
                Message::Ping(b) => Some(tokio_tungstenite::tungstenite::Message::Ping(b.into())),
                Message::Pong(b) => Some(tokio_tungstenite::tungstenite::Message::Pong(b.into())),
                Message::Close(c) => {
                    Some(tokio_tungstenite::tungstenite::Message::Close(c.map(|f| {
                        tokio_tungstenite::tungstenite::protocol::CloseFrame {
                            code: f.code.into(),
                            reason: f.reason.clone().into(),
                        }
                    })))
                }
            };
            let Some(m) = m else { continue };
            if up_sink.send(m).await.is_err() {
                break;
            }
        }
        let _ = up_sink.close().await;
    });

    let mut u2c = tokio::spawn(async move {
        while let Some(Ok(m)) = up_stream.next().await {
            let msg = match m {
                tokio_tungstenite::tungstenite::Message::Text(t) => {
                    Some(Message::Text(t.as_str().into()))
                }
                tokio_tungstenite::tungstenite::Message::Binary(b) => {
                    Some(Message::Binary(b.into()))
                }
                tokio_tungstenite::tungstenite::Message::Ping(b) => Some(Message::Ping(b.into())),
                tokio_tungstenite::tungstenite::Message::Pong(b) => Some(Message::Pong(b.into())),
                tokio_tungstenite::tungstenite::Message::Close(c) => {
                    let _ = client_sink
                        .send(Message::Close(c.map(|f| CloseFrame {
                            code: f.code.into(),
                            reason: f.reason.clone().into(),
                        })))
                        .await;
                    break;
                }
                _ => None,
            };
            let Some(msg) = msg else { continue };
            if client_sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    tokio::select! {
        _ = &mut c2u => {}
        _ = &mut u2c => {}
    }
    c2u.abort();
    u2c.abort();
}
