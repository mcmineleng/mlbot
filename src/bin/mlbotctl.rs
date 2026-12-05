//! mlbotctl：通过万能 socket（MLBOT_SOCKET）发控制命令。
//! 用法：mlbotctl <tcp://host:port|unix:/path> <register|raw> [json]
//! 示例：mlbotctl /tmp/ml.sock register '["event"]'

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        eprintln!("usage: mlbotctl <tcp://host:port|unix:/path> <register|raw> [json]");
        std::process::exit(2);
    }

    // 不引入非 dyn 兼容的扩展 trait，只用基础的 AsyncRead/AsyncWrite trait 对象。
    let (mut reader, mut writer): (
        Box<dyn AsyncRead + Send + Unpin>,
        Box<dyn AsyncWrite + Send + Unpin>,
    ) = if args[1].starts_with("tcp://") {
        let r = args[1].trim_start_matches("tcp://");
        let s = tokio::net::TcpStream::connect(r).await?;
        let (rd, wr) = s.into_split();
        (Box::new(rd), Box::new(wr))
    } else {
        let p = args[1].trim_start_matches("unix://").trim_start_matches("unix:");
        let s = tokio::net::UnixStream::connect(p).await?;
        let (rd, wr) = s.into_split();
        (Box::new(rd), Box::new(wr))
    };

    let line = if args[2] == "register" && args.len() > 3 {
        format!(r#"{{"type":"register","id":"ctl","capabilities":{}}}"#, args[3])
    } else {
        r#"{"type":"register","id":"ctl","capabilities":["event"]}"#.to_string()
    };
    writer.write_all(format!("{line}\n").as_bytes()).await?;
    writer.flush().await?;

    let mut buf = vec![0u8; 4096];
    let n = reader.read(&mut buf).await?;
    print!("{}", String::from_utf8_lossy(&buf[..n]));
    Ok(())
}
