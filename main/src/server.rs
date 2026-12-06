//! 万能 socket 服务：父为服务端、子（插件）为客户端，NDJSON 帧。
//! 负责：插件注册、HTTP/WS 回包关联、action 响应回收、事件广播入口。

use crate::log;
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot};

use crate::bus::Bus;
use crate::codec;
use crate::config::SchemeEndpoint;
use crate::net::Listener;
use crate::pluginsock::PluginSockAlloc;
use crate::proto::{Envelope, HttpReady, RegisterOk};

/// 启动框架通信 Socket 监听。
/// `cancel` 触发时（SIGHUP 重载 / 退出）停止 accept、关闭所有已连接插件、
/// 并通过 drop listener 取消绑定（释放 socket 文件/端口）。
/// `conns` 用于把每个已接受连接的 AbortHandle 上报给调用方，便于统一关闭。
pub async fn serve(
    se: &SchemeEndpoint,
    bus: Bus,
    mut cancel: oneshot::Receiver<()>,
    conns: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    socks: PluginSockAlloc,
) -> anyhow::Result<()> {
    let listener = crate::net::listen(&se.ep)?;
    let uri = se.as_socket_str();
    log::emit(log::Ev::UniversalListen { uri: uri.clone() });
    loop {
        tokio::select! {
            _ = &mut cancel => {
                // 关闭所有已连接插件，再 drop listener 完成解绑
                for h in conns.lock().unwrap().drain(..) {
                    h.abort();
                }
                log::emit(log::Ev::UniversalClose { uri });
                return Ok(());
            }
            accepted = accept_one(&listener) => {
                let (stream, _) = accepted?;
                let bus = bus.clone();
                let socks = socks.clone();
                let peer = stream_peer(&stream);
                let h = tokio::spawn(async move {
                    if let Err(e) = handle_conn(stream, bus, socks, peer).await {
                        log::emit(log::Ev::PluginConnEnd { reason: e.to_string() });
                    }
                }).abort_handle();
                conns.lock().unwrap().push(h);
            }
        }
    }
}

/// 单次 accept 的 async 封装，便于放进 tokio::select! 分支。
async fn accept_one(listener: &Listener) -> anyhow::Result<(crate::net::Stream, Option<String>)> {
    Ok(match listener {
        Listener::Tcp(l) => {
            let (s, p) = l.accept().await?;
            (crate::net::Stream::Tcp(s), Some(p.to_string()))
        }
        Listener::Unix(l) => {
            let (s, _) = l.accept().await?;
            (crate::net::Stream::Unix(s), None)
        }
    })
}

fn stream_peer(_s: &crate::net::Stream) -> String {
    "plugin".to_string()
}

async fn handle_conn(
    stream: crate::net::Stream,
    bus: Bus,
    socks: PluginSockAlloc,
    _peer: String,
) -> anyhow::Result<()> {
    let (reader, writer) = stream.split();
    let (out_tx, out_rx) = mpsc::channel::<Envelope>(128);
    let registered = Arc::new(tokio::sync::Mutex::new(Option::<String>::None));

    // 写循环
    let writer_task = tokio::spawn(codec::write_loop(writer, out_rx));

    // 读循环：解析帧并按类型分发
    let bus_r = bus.clone();
    let out_r = out_tx.clone();
    let reg_r = registered.clone();
    let socks_r = socks.clone();
    codec::read_loop(reader, move |env| {
        let bus = bus_r.clone();
        let out = out_r.clone();
        let reg = reg_r.clone();
        let socks = socks_r.clone();
        tokio::spawn(async move {
            match env {
                Envelope::Register(reg_msg) => {
                    let id = reg_msg.id.clone();
                    let caps = reg_msg.capabilities.clone();
                    let ok = bus.register(reg_msg, out.clone());
                    let reply = match ok {
                        Ok(()) => {
                            *reg.lock().await = Some(id.clone());
                            // 声明 http/ws 能力 -> 分配独占 UDS 路径下发（框架不绑定）
                            let wants_http = caps.iter().any(|c| c == crate::proto::CAP_HTTP)
                                || caps.iter().any(|c| c == crate::proto::CAP_WS);
                            let http_sock = if wants_http {
                                match socks.allocate(&id).await {
                                    Ok(p) => Some(p),
                                    Err(e) => {
                                        log::emit(log::Ev::HttpConnError {
                                            local: id.clone(),
                                            reason: format!("分配插件 UDS 失败: {e}"),
                                        });
                                        None
                                    }
                                }
                            } else {
                                None
                            };
                            Envelope::RegisterOk(RegisterOk {
                                r#type: "register_ok".into(),
                                id,
                                socket: std::env::var("MLBOT_SOCKET").unwrap_or_default(),
                                http_sock,
                                error: None,
                            })
                        }
                        Err(e) => Envelope::RegisterOk(RegisterOk {
                            r#type: "register_ok".into(),
                            id,
                            socket: String::new(),
                            http_sock: None,
                            error: Some(e),
                        }),
                    };
                    let _ = out.send(reply).await;
                }
                Envelope::HttpReady(HttpReady { id, sock, capabilities, .. }) => {
                    let caps = if capabilities.is_empty() {
                        vec![crate::proto::CAP_HTTP.to_string(), crate::proto::CAP_WS.to_string()]
                    } else {
                        capabilities
                    };
                    match socks.mark_ready(&id, sock, &caps) {
                        Ok(rec) => log::emit(log::Ev::PluginHttpReady {
                            id: rec.id,
                            sock: rec.sock,
                            ws: rec.ws,
                        }),
                        Err(e) => log::emit(log::Ev::HttpConnError {
                            local: id.clone(),
                            reason: format!("http_ready 处理失败: {e}"),
                        }),
                    }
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
                Envelope::LogQuery(q) => {
                    use crate::log::{self, LogFilter};
                    let flt = LogFilter {
                        latest: q.latest,
                        earliest: q.earliest,
                        from: q.from,
                        to: q.to,
                        since: q.since.clone(),
                        until: q.until.clone(),
                        min_level: q.min_level.clone(),
                        source: q.source.clone(),
                        target: q.target.clone(),
                        asc: q.asc,
                    };
                    let logs = log::query_logs(&flt);
                    let total = logs.len();
                    let resp = crate::proto::LogQueryResp {
                        r#type: "log_query_resp".into(),
                        id: q.id.clone(),
                        ok: true,
                        data: serde_json::json!({ "logs": logs, "count": total }),
                    };
                    let _ = out.send(Envelope::LogQueryResp(resp)).await;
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
        socks.drop_plugin(&id).await;
    }
    Ok(())
}
