//! mlbotctl：通过万能 socket（MLBOT_SOCKET）发控制命令。
//! 用法：mlbotctl <socket> register|ping|send <json...>
//! 示例：mlbotctl /tmp/ml.sock register '{"id":"p1","capabilities":["event"]}'

use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        eprintln!("usage: mlbotctl <tcp://host:port|unix:/path> <register|raw> [json]");
        std::process::exit(2);
    }
    let mut stream: Box<dyn AsyncRW> = if args[1].starts_with("tcp://") {
        let r = args[1].trim_start_matches("tcp://");
        Box::new(tokio::net::TcpStream::connect(r).await?)
    } else {
        let p = args[1].trim_start_matches("unix://").trim_start_matches("unix:");
        Box::new(tokio::net::UnixStream::connect(p).await?)
    };
    let line = if args[2] == "register" && args.len() > 3 {
        format!("{{\"type\":\"register\",\"id\":\"ctl\",\"capabilities\":{}}}", args[3])
    } else {
        r#"{"type":"register","id":"ctl","capabilities":["event"]}"#.to_string()
    };
    stream.write_all(format!("{line}\n").as_bytes()).await?;
    let mut buf = vec![0u8; 4096];
    let n = stream.read(&mut buf).await?;
    print!("{}", String::from_utf8_lossy(&buf[..n]));
    Ok(())
}

trait AsyncRW: AsyncReadExt + AsyncWriteExt + Unpin + Send {}
impl<T: AsyncReadExt + AsyncWriteExt + Unpin + Send> AsyncRW for T {}
