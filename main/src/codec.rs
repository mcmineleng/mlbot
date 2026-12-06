//! 万能 socket 帧编解码：NDJSON（每行一个 JSON Envelope）。

use crate::log;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

use crate::proto::Envelope;

/// 读循环：逐行解析 Envelope，直到连接关闭或非法帧。
pub async fn read_loop<R>(reader: R, mut on_msg: impl FnMut(Envelope))
where
    R: AsyncRead + Unpin,
{
    let mut br = BufReader::new(reader);
    let mut buf = String::new();
    loop {
        buf.clear();
        match br.read_line(&mut buf).await {
            Ok(0) => break,
            Ok(_) => {
                let line = buf.trim();
                if line.is_empty() {
                    continue;
                }
                match serde_json::from_str::<Envelope>(line) {
                    Ok(env) => on_msg(env),
                    Err(e) => log::emit(log::Ev::BadFrame { reason: e.to_string(), line: line.to_string() }),
                }
            }
            Err(e) => {
                log::emit(log::Ev::ReadConnEnd { reason: e.to_string() });
                break;
            }
        }
    }
}

/// 写循环：从 mpsc 收取 Envelope 写出行。
pub async fn write_loop<W>(mut writer: W, mut rx: tokio::sync::mpsc::Receiver<Envelope>)
where
    W: AsyncWrite + Unpin,
{
    while let Some(env) = rx.recv().await {
        match serde_json::to_string(&env) {
            Ok(mut s) => {
                s.push('\n');
                if writer.write_all(s.as_bytes()).await.is_err() {
                    break;
                }
                let _ = writer.flush().await;
            }
            Err(e) => log::emit(log::Ev::SerializeFailed { reason: e.to_string() }),
        }
    }
}
