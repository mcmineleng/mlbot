//! 万能 socket 服务：父为服务端、子（插件）为客户端，NDJSON 帧。
//! 负责：插件注册、HTTP/WS 回包关联、action 响应回收、事件广播入口。

use crate::log;
use std::sync::Arc;

use tokio::sync::mpsc;

use crate::bus::Bus;
use crate::codec;
use crate::config::SchemeEndpoint;
use crate::net::Listener;
use crate::proto::{Envelope, RegisterOk};

pub async fn serve(se: &SchemeEndpoint, bus: Bus) -> anyhow::Result<()> {
    let listener = crate::net::listen(&se.ep)?;
    log::emit(log::Ev::UniversalListen { uri: se.as_socket_str() });
    loop {
        let (stream, _) = match &listener {
            Listener::Tcp(l) => {
                let (s, p) = l.accept().await?;
                (crate::net::Stream::Tcp(s), Some(p.to_string()))
            }
            Listener::Unix(l) => {
                let (s, _) = l.accept().await?;
                (crate::net::Stream::Unix(s), None)
            }
        };
        let bus = bus.clone();
        let peer = stream_peer(&stream);
        tokio::spawn(async move {
            if let Err(e) = handle_conn(stream, bus, peer).await {
                log::emit(log::Ev::PluginConnEnd { reason: e.to_string() });
            }
        });
    }
}

fn stream_peer(_s: &crate::net::Stream) -> String {
    "plugin".to_string()
}

async fn handle_conn(stream: crate::net::Stream, bus: Bus, _peer: String) -> anyhow::Result<()> {
    let (reader, writer) = stream.split();
    let (out_tx, out_rx) = mpsc::channel::<Envelope>(128);
    let registered = Arc::new(tokio::sync::Mutex::new(Option::<String>::None));

    // 写循环
    let writer_task = tokio::spawn(codec::write_loop(writer, out_rx));

    // 读循环：解析帧并按类型分发
    let bus_r = bus.clone();
    let out_r = out_tx.clone();
    let reg_r = registered.clone();
    codec::read_loop(reader, move |env| {
        let bus = bus_r.clone();
        let out = out_r.clone();
        let reg = reg_r.clone();
        tokio::spawn(async move {
            match env {
                Envelope::Register(reg_msg) => {
                    let id = reg_msg.id.clone();
                    let ok = bus.register(reg_msg, out.clone());
                    let reply = match ok {
                        Ok(()) => {
                            *reg.lock().await = Some(id.clone());
                            Envelope::RegisterOk(RegisterOk {
                                r#type: "register_ok".into(),
                                id,
                                socket: std::env::var("MLBOT_SOCKET").unwrap_or_default(),
                                error: None,
                            })
                        }
                        Err(e) => Envelope::RegisterOk(RegisterOk {
                            r#type: "register_ok".into(),
                            id,
                            socket: String::new(),
                            error: Some(e),
                        }),
                    };
                    let _ = out.send(reply).await;
                }
                Envelope::HttpResponse(resp) => bus.fulfill(&resp.id.clone(), Envelope::HttpResponse(resp)),
                Envelope::ActionResponse(ar) => bus.fulfill(&ar.id.clone(), Envelope::ActionResponse(ar)),
                Envelope::Action(act) => bus.emit_action(act).await,
                Envelope::WsFrame(f) => {
                    if let Some(tx) = bus.ws_conn_tx(&f.id) {
                        let _ = tx.send(Envelope::WsFrame(f)).await;
                    }
                }
                Envelope::WsClose(c) => {
                    if let Some(tx) = bus.ws_conn_tx(&c.id) {
                        let _ = tx.send(Envelope::WsClose(c)).await;
                    }
                }
                Envelope::Event(ev) => {
                    // 适配器插件投递平台事件 -> 分发指令
                    let bus2 = bus.clone();
                    let prefix = bus.command_prefix();
                    tokio::spawn(async move { crate::dispatch::dispatch(&bus2, &prefix, &ev).await });
                }
                Envelope::Log(entry) => log::emit_plugin(entry),
                _ => {}
            }
        });
    })
    .await;

    writer_task.abort();
    if let Some(id) = registered.lock().await.take() {
        bus.unregister(&id);
    }
    Ok(())
}
