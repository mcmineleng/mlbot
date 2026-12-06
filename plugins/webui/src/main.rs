//! 假 WebUI 插件：声明 http 能力，以**根路由模式**接管 "/"（http_root）。
//! 根路由把自己置于最底层、不覆盖已有路由：任何没有被其它插件更具体路由命中的请求，
//! 都会落到本插件，回 200 + <h1>Hello MLBot!</h1>。因此 /、/foo、/任意路径 都返回 Hello，
//! 除非别的插件用精确或后缀模式抢先认领了对应路径。
//!
//! 运行前需由主程序拉起并注入 MLBOT_SOCKET；也可手动：
//!   MLBOT_SOCKET=unix:./test/test.sock cargo run --manifest-path plugins/webui/Cargo.toml

use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, UnixStream};
use base64::Engine;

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

async fn connect(sock: &str) -> std::io::Result<Stream> {
    if let Some(addr) = sock.strip_prefix("tcp://") {
        Ok(Stream::Tcp(TcpStream::connect(addr).await?))
    } else {
        let path = sock
            .strip_prefix("unix://")
            .or_else(|| sock.strip_prefix("unix:"))
            .unwrap_or(sock);
        Ok(Stream::Unix(UnixStream::connect(path).await?))
    }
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
    writer.write_all(format!("{reg}\n").as_bytes()).await?;
    writer.flush().await?;

    // 读注册回包
    if let Ok(Some(first)) = lines.next_line().await {
        eprintln!("[webui] 注册回包: {first}");
    }

    // 读循环：收到 http_request 即回 Hello
    while let Ok(Some(line)) = lines.next_line().await {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        if v.get("type").and_then(|x| x.as_str()) != Some("http_request") {
            continue;
        }
        let id = v.get("id").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let body_b64 = base64::engine::general_purpose::STANDARD.encode(BODY.as_bytes());
        let resp = serde_json::json!({
            "type": "http_response",
            "id": id,
            "status": 200,
            "headers": [["Content-Type", "text/html; charset=utf-8"]],
            "body_b64": body_b64
        });
        if let Err(e) = writer.write_all(format!("{resp}\n").as_bytes()).await {
            eprintln!("[webui] 写回包失败: {e}");
            break;
        }
        let _ = writer.flush().await;
    }
    Ok(())
}
