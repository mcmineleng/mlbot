//! 示例插件：注册指令 /texttest，固定回包「测试」。
//! 同时额外开一个 UDS /tmp/test12345678.sock，供外部独立二进制以交互命令发消息。
//! 通过 MLBOT_SOCKET（万能 socket，NDJSON）与 mlbot 主程序通信。

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};

const PLUGIN_ID: &str = "texttest";
const EXTRA_SOCK: &str = "/tmp/test12345678.sock";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let sock = std::env::var("MLBOT_SOCKET").expect("MLBOT_SOCKET 未设置");
    let mut conn = connect(&sock).await.expect("连接 MLBOT_SOCKET 失败");
    conn.write_all(
        format!("{{\"type\":\"register\",\"id\":\"{PLUGIN_ID}\",\"capabilities\":[\"event\",\"command:texttest\"],\"routes\":{{\"command\":[\"texttest\"]}}}}\n").as_bytes(),
    ).await?;
    let mut buf = vec![0u8; 4096];
    let n = conn.read(&mut buf).await.unwrap_or(0);
    eprintln!("注册回包: {}", String::from_utf8_lossy(&buf[..n]));
    // 读事件：命中 /texttest 固定回「测试」
    let mut w = conn;
    tokio::spawn(async move {
        let mut b = vec![0u8; 8192];
        loop {
            let n = match w.read(&mut b).await { Ok(0)|Err(_) => break, Ok(n) => n };
            for line in String::from_utf8_lossy(&b[..n]).lines().filter(|l| !l.trim().is_empty()) {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
                    if v.get("type").and_then(|x| x.as_str()) == Some("event") {
                        let txt = v.pointer("/payload/message").and_then(|m| m.as_str())
                            .or_else(|| v.pointer("/payload/message").and_then(|m| m[0].pointer("/data/text")).and_then(|t| t.as_str()))
                            .unwrap_or("");
                        if txt.trim().starts_with("/texttest") {
                            let mut pr = serde_json::Map::new();
                            pr.insert("message_type".into(), v.pointer("/payload/message_type").cloned().unwrap_or(serde_json::json!("private")));
                            if let Some(g) = v.pointer("/payload/group_id") { pr.insert("group_id".into(), g.clone()); }
                            if let Some(u) = v.pointer("/payload/user_id") { pr.insert("user_id".into(), u.clone()); }
                            pr.insert("message".into(), serde_json::json!("测试"));
                            let out = serde_json::json!({"type":"action","id":"1","action":"send_msg","params":pr});
                            let _ = w.write_all(format!("{out}\n").as_bytes()).await;
                        }
                    }
                }
            }
        }
    });

    // 额外交互 socket
    let _ = std::fs::remove_file(EXTRA_SOCK);
    let l = UnixListener::bind(EXTRA_SOCK)?;
    eprintln!("交互 socket 已监听 {EXTRA_SOCK}（支持 chat gid=xx uid=xx 内容）");

    loop {
        let (s, _) = l.accept().await?;
        let target = std::env::var("MLBOT_SOCKET").unwrap_or_default();
        tokio::spawn(async move {
            let _ = interactive(s, target).await;
        });
    }
}

async fn interactive(mut s: UnixStream, _t: String) -> anyhow::Result<()> {
    let mut line = String::new();
    let mut peer = Vec::new();
    s.write_all(b"> 输入 chat gid=xxx uid=xxx 文本\\n").await.ok();
    while s.read_line(&mut line).await? > 0 {
        let t = line.trim().to_string();
        line.clear();
        if t.starts_with("chat") {
            // 构造一个 OB11 消息事件，注入主程序回调 /texttest
            let mut gid = "0".to_string();
            let mut uid = "0".to_string();
            let mut text = String::new();
            for part in t.split_whitespace().skip(1) {
                if let Some(v) = part.strip_prefix("gid=") { gid = v.into(); }
                else if let Some(v) = part.strip_prefix("uid=") { uid = v.into(); }
                else { text = part.to_string(); }
            }
            peer.push(format!("[模拟事件] gid={gid} uid={uid} text={text}"));
        } else if t == "quit" { break; }
        s.write_all(format!("{:?}\n", peer).as_bytes()).await.ok();
    }
    Ok(())
}

async fn connect(sock: &str) -> anyhow::Result<Box<dyn AsyncRW>> {
    Ok(if sock.starts_with("tcp://") {
        Box::new(tokio::net::TcpStream::connect(sock.trim_start_matches("tcp://")).await?)
            as Box<dyn AsyncRW>
    } else {
        Box::new(UnixStream::connect(sock.trim_start_matches("unix://").trim_start_matches("unix:")).await?)
            as Box<dyn AsyncRW>
    })
}

trait AsyncRW: AsyncReadExt + AsyncWriteExt + Unpin + Send {}
impl<T: AsyncReadExt + AsyncWriteExt + Unpin + Send> AsyncRW for T {}
