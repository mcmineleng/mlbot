//! 假 WebUI 插件：声明 http 能力，以**根路由模式**接管 "/"（http_root）。
//! 根路由把自己置于最底层、不覆盖已有路由：任何没有被其它插件更具体路由命中的请求，
//! 都会落到本插件，回 200 + <h1>Hello MLBot!</h1>。因此 /、/foo、/任意路径 都返回 Hello，
//! 除非别的插件用精确或后缀模式抢先认领了对应路径。
//!
//! 运行前需由主程序拉起并注入 MLBOT_SOCKET；也可手动：
//!   MLBOT_SOCKET=unix:./test/test.sock cargo run --manifest-path plugins/webui/Cargo.toml

use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, UnixStream};
use tower::ServiceExt;

const PLUGIN_ID: &str = "webui";
const BODY: &str = "<h1>Hello MLBot!</h1>";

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


/// 连接框架万能 socket（控制帧仍走 NDJSON 文本行）
async fn connect(sock: &str) -> std::io::Result<Stream> {
    if let Some(addr) = sock.strip_prefix("tcp://") {
        Ok(Stream::Tcp(TcpStream::connect(addr).await?))
    } else {
        let path = sock.strip_prefix("unix://").unwrap_or(sock);
        Ok(Stream::Unix(UnixStream::connect(path).await?))
    }
}

async fn send_line<W: AsyncWrite + Unpin>(w: &mut W, v: &serde_json::Value) -> std::io::Result<()> {
    let mut s = serde_json::to_string(v).unwrap_or_default();
    s.push('\n');
    w.write_all(s.as_bytes()).await?;
    w.flush().await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sock = std::env::var("MLBOT_SOCKET").expect("MLBOT_SOCKET 未设置");
    let conn = connect(&sock).await.expect("连接 MLBOT_SOCKET 失败");
    let (reader, mut writer) = tokio::io::split(conn);
    let mut lines = BufReader::new(reader).lines();

    // 注册：http 能力，根路由模式接管 "/"（兜底，不覆盖他人路由）
    let reg = serde_json::json!({
        "type": "register",
        "id": PLUGIN_ID,
        "capabilities": ["http"],
        "routes": { "http_root": ["/"] }
    });
    send_line(&mut writer, &reg).await?;

    // 读注册回包，拿框架分配的独占 UDS 路径
    let http_sock = if let Ok(Some(first)) = lines.next_line().await {
        eprintln!("[webui] 注册回包: {first}");
        serde_json::from_str::<serde_json::Value>(&first)
            .ok()
            .and_then(|v| v.get("http_sock").and_then(|x| x.as_str()).map(|s| s.to_string()))
    } else {
        None
    };
    let http_sock = match http_sock {
        Some(s) if !s.is_empty() => s,
        _ => {
            eprintln!("[webui] 未收到 http_sock，退出");
            return Ok(());
        }
    };

    // 自己在分配的 UDS 上起 HTTP 服务（仅 UDS）
    let _ = tokio::fs::remove_file(&http_sock).await;
    let uds = tokio::net::UnixListener::bind(&http_sock)
        .unwrap_or_else(|e| panic!("绑定 {} 失败: {e}", http_sock));
    eprintln!("[webui] HTTP 监听 unix:{http_sock}");

    let app = axum::Router::new().fallback(axum::routing::any(handler));
    let serve_task = tokio::spawn(async move {
        loop {
            let (stream, _) = uds.accept().await.expect("accept 失败");
            let io = hyper_util::rt::TokioIo::new(stream);
            let app = app.clone();
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req| {
                    let app = app.clone();
                    async move { app.oneshot(req).await }
                });
                if let Err(e) = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new())
                    .serve_connection_with_upgrades(io, svc)
                    .await
                {
                    eprintln!("[webui] 连接处理异常: {e}");
                }
            });
        }
    });

    // 通知框架：已绑定可用
    let ready = serde_json::json!({
        "type": "http_ready",
        "id": PLUGIN_ID,
        "sock": http_sock,
        "capabilities": ["http"],
    });
    send_line(&mut writer, &ready).await?;
    eprintln!("[webui] 已发送 http_ready");

    // 控制连接保持：框架断线则退出
    let mut buf = String::new();
    while let Ok(Some(_)) = lines.next_line().await {
        buf.clear();
    }
    serve_task.abort();
    let _ = tokio::fs::remove_file(&http_sock).await;
    Ok(())
}

async fn handler() -> axum::response::Response<String> {
    axum::response::Response::new(BODY.to_string())
}
