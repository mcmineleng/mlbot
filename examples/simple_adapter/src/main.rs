//! 示例适配器：把 stdin 交互输入转成 OneBot v12 消息事件，通过反向 WS
//! （ws://127.0.0.1:3001，对应 connect.adapter.uri）连入 mlbot 主程序。
//! 用法：chat gid=100 uid=1 /texttest

use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::var("MLBOT_ADAPTER_URL").unwrap_or_else(|_| "ws://127.0.0.1:3001".into());
    let (mut ws, _) = tokio_tungstenite::connect_async(&url).await?;
    // OB12 握手
    ws.send(Message::Text(
        r#"{"meta":{"impl":"mlbot-simple-adapter","version":"0.1.0"},"params":{}}"#.into(),
    ))
    .await?;
    println!("已连接 {url}。输入：chat gid=100 uid=1 /texttest");

    let (mut tx, mut rx) = ws.split();
    let reader = tokio::spawn(async move {
        while let Some(Ok(m)) = rx.next().await {
            if let Message::Text(t) = m {
                println!("[主程序] {t}");
            }
        }
    });
    let mut line = String::new();
    while tokio::io::AsyncReadExt::read_line(&mut tokio::io::stdin(), &mut line).await? > 0 {
        let t = line.trim().to_string();
        line.clear();
        if t.starts_with("chat") {
            let mut gid = "0".to_string();
            let mut uid = "0".to_string();
            let mut text = String::new();
            for part in t.split_whitespace().skip(1) {
                if let Some(v) = part.strip_prefix("gid=") { gid = v.into(); }
                else if let Some(v) = part.strip_prefix("uid=") { uid = v.into(); }
                else { text = part.to_string(); }
            }
            let msg = serde_json::json!({
                "id": uuid(), "type": "message", "detail_type": "group",
                "group_id": gid, "user_id": uid,
                "message": [{"type":"text","data":{"text": text}}],
                "detail": {"platform":"simple","group_id": gid, "user_id": uid}
            });
            tx.send(Message::Text(msg.to_string())).await?;
        }
    }
    reader.abort();
    Ok(())
}

fn uuid() -> String {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos().to_string())
        .unwrap_or_else(|_| "0".into())
}
