//! 假 WebUI 插件：声明 http 能力，接管路径 "/"（精确匹配，不接管子路径）。
//! 通过 MLBOT_SOCKET（NDJSON）与 mlbot 主程序通信：注册后进入读循环，
//! 每收到一帧 http_request，无论 method/path 都回 200 + <h1>Hello MLBot!</h1>。
//!
//! 运行前需由主程序拉起并注入 MLBOT_SOCKET；也可手动：
//!   MLBOT_SOCKET=unix:./test/test.sock cargo run --manifest-path plugins/webui/Cargo.toml

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

const PLUGIN_ID: &str = "webui";
const BODY: &str = "<h1>Hello MLBot!</h1>";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let sock = std::env::var("MLBOT_SOCKET").expect("MLBOT_SOCKET 未设置");
    let mut conn = connect(&sock).await.expect("连接 MLBOT_SOCKET 失败");

    // 注册：http 能力，精确接管 "/"（子路径不接管，交由框架空 200 兜底）
    let reg = serde_json::json!({
        "type": "register",
        "id": PLUGIN_ID,
        "capabilities": ["http"],
        "routes": { "http": ["/"] }
    });
    conn.write_all(format!("{reg}\n").as_bytes()).await?;

    let (reader, mut writer) = conn.split();
    let mut lines = BufReader::new(reader).lines();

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
    }
    Ok(())
}

async fn connect(sock: &str) -> anyhow::Result<Box<dyn AsyncRW>> {
    Ok(if let Some(addr) = sock.strip_prefix("tcp://") {
        Box::new(tokio::net::TcpStream::connect(addr).await?) as Box<dyn AsyncRW>
    } else {
        let path = sock.strip_prefix("unix://").or_else(|| sock.strip_prefix("unix:")).unwrap_or(sock);
        Box::new(UnixStream::connect(path).await?) as Box<dyn AsyncRW>
    })
}

trait AsyncRW: AsyncReadExt + AsyncWriteExt + Unpin + Send {}
impl<T: AsyncReadExt + AsyncWriteExt + Unpin + Send> AsyncRW for T {}
