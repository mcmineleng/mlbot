//! HTTP 入口：默认访问返回空 200；若路径被插件注册（http 能力），
//! 则通过万能 socket 把请求以 NDJSON 转发给插件，用唯一 id 关联回包。
//! 复用同一 http.uri 配置，WS 升级也走这里（见 ws.rs）。

use crate::log;
use axum::body::Body;
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;

use futures_util::StreamExt as _;
use http_body_util::BodyStream;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConn;
use tower::ServiceExt as _;

use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

use tokio::net::UnixStream;

use crate::bus::Bus;
use crate::net::HttpListener;
use crate::pluginsock::PluginSockAlloc;
use crate::ws;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) bus: Bus,
    pub(crate) local: String,
    pub(crate) socks: PluginSockAlloc,
}

/// 启动一个 HTTP/WS 监听端点。
/// `cancel` 触发时（SIGHUP 重载 / 退出）停止 accept、关闭已连接、drop listener 解绑。
/// `conns` 上报每个连接的 AbortHandle 便于统一关闭。
/// 同时支持普通 HTTP 路由与 WS 升级（见 fallback_handler 的 is_ws_upgrade 分支）：
/// TCP 走 axum::serve + graceful_shutdown；UDS/FD 走 hyper-util 手动 accept + serve_connection_with_upgrades，
/// 该 builder 自动处理 HTTP/1.1 升级，故 WS 路由在 UDS 上同样生效。
pub async fn serve(
    se: &crate::config::SchemeEndpoint,
    bus: Bus,
    cancel: oneshot::Receiver<()>,
    conns: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    socks: PluginSockAlloc,
) -> anyhow::Result<()> {
    let local = se.as_socket_str();
    let state = AppState {
        bus,
        local: local.clone(),
        socks,
    };
    let app = Router::new()
        .fallback(any(fallback_handler))
        .with_state(state);

    let listener = crate::net::listen_http(se)?;
    match listener {
        HttpListener::Tcp(l) => {
            log::emit(log::Ev::HttpListen { uri: local.clone() });
            // axum 的 graceful_shutdown：cancel 触发后停止接收新连接、等存量收尾
            let shutdown = async move {
                let _ = cancel.await;
                for h in conns.lock().unwrap().drain(..) {
                    h.abort();
                }
            };
            if let Err(e) = axum::serve(l, app).with_graceful_shutdown(shutdown).await {
                // 取消导致的关闭不算错误，其余上抛
                return Err(e.into());
            }
            log::emit(log::Ev::HttpClose { uri: local });
        }
        HttpListener::Unix(l) => {
            log::emit(log::Ev::HttpListen { uri: local.clone() });
            let mut cancel = cancel;
            loop {
                tokio::select! {
                    _ = &mut cancel => {
                        for h in conns.lock().unwrap().drain(..) {
                            h.abort();
                        }
                        log::emit(log::Ev::HttpClose { uri: local });
                        return Ok(());
                    }
                    accepted = l.accept() => {
                        let (stream, _peer) = accepted?;
                        let app = app.clone();
                        let conns = conns.clone();
                        let h = tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            // 每连接一个 service_fn：把 hyper 的 Incoming body 交给 axum Router。
                            // axum Router 对请求 body 泛型，Incoming 满足其 HttpBody 约束，无需转码。
                            let svc = service_fn(move |req| {
                                let app = app.clone();
                                async move { app.oneshot(req).await }
                            });
                            if let Err(e) = AutoConn::new(TokioExecutor::new())
                                .serve_connection_with_upgrades(io, svc)
                                .await
                            {
                                // 客户端断连/协议错误属常态，仅记录，不打断监听循环
                                log::emit(log::Ev::HttpConnError {
                                    local: "unix".to_string(),
                                    reason: e.to_string(),
                                });
                            }
                        }).abort_handle();
                        conns.lock().unwrap().push(h);
                    }
                }
            }
        }
    }
    Ok(())
}

/// 兜底：查路由表。命中则转发给插件；否则返回空 200。
async fn fallback_handler(State(st): State<AppState>, req: Request) -> Response {
    let path = req.uri().path().to_string();

    // WS 升级请求：若该路径被 ws 插件注册，交由 ws 模块代理
    if is_ws_upgrade(req.headers()) {
        if let Some(owner) = st.bus.lookup_ws(&path) {
            let sock = match st.socks.get(&owner) {
                Some(r) if r.ws => r.sock,
                _ => return StatusCode::BAD_GATEWAY.into_response(),
            };
            let (mut parts, body) = req.into_parts();
            let ws = match axum::extract::ws::WebSocketUpgrade::from_request_parts(&mut parts, &())
                .await
            {
                Ok(w) => w,
                Err(_) => return bad_request(),
            };
            let req2 = Request::from_parts(parts, body);
            let peer = req2
                .headers()
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("ws-client")
                .to_string();
            log::emit(log::Ev::WsUpgrade {
                path: path.clone(),
                owner: owner.clone(),
            });
            return ws.on_upgrade(move |socket| ws::proxy_uds(sock, path, peer, socket));
        }
    }

    let owner = match st.bus.lookup_http(&path) {
        Some(o) => o,
        None => {
            // 默认：空 200
            return Response::builder()
                .status(StatusCode::OK)
                .body(Body::empty())
                .unwrap();
        }
    };
    let rec = match st.socks.get(&owner) {
        Some(r) if r.http => r,
        _ => {
            log::emit(log::Ev::PluginHttpNotReady { id: owner });
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };
    // 反代：每个请求新连插件 UDS，原样转发
    let stream = match UnixStream::connect(&rec.sock).await {
        Ok(s) => s,
        Err(e) => {
            log::emit(log::Ev::HttpConnError {
                local: rec.sock,
                reason: e.to_string(),
            });
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };
    let mut req = req;
    req.headers_mut()
        .insert("x-forwarded-for", st.local.parse().unwrap());
    req.headers_mut().insert("host", "mlbot".parse().unwrap());
    match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await {
        Ok((mut sender, conn)) => {
            tokio::spawn(async move {
                let _ = conn.await;
            });
            match sender.send_request(req).await {
                Ok(resp) => {
                    let (parts, body) = resp.into_parts();
                    let mut b = Response::builder().status(parts.status);
                    if let Some(hm) = b.headers_mut() {
                        *hm = parts.headers;
                    }
                    let stream =
                        BodyStream::new(body).map(|r| r.map(|f| f.into_data().unwrap_or_default()));
                    return b.body(Body::from_stream(stream)).unwrap();
                }
                Err(e) => log::emit(log::Ev::HttpConnError {
                    local: rec.sock,
                    reason: e.to_string(),
                }),
            }
        }
        Err(e) => log::emit(log::Ev::HttpConnError {
            local: rec.sock,
            reason: e.to_string(),
        }),
    }
    StatusCode::BAD_GATEWAY.into_response()
}
fn bad_request() -> Response {
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .body(Body::empty())
        .unwrap()
}

fn is_ws_upgrade(h: &HeaderMap) -> bool {
    h.get(axum::http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false)
}
