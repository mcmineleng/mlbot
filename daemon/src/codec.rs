//! 万能 socket 帧编解码：真正的 WebSocket，统一根端点。
//!
//! - 文本帧：顶层严格两字段 `{"type": "...", "data": ...}`。
//!   * type="event"        —— data 承载原 Envelope（register/log/ctl/install/http/ws ...）。
//!   * type="onebot:v11"   —— data 承载原始 OB11 帧（事件 / action）。
//!   回包同理：框架侧统一按此格式包一层后写出。
//! - 二进制帧：payload = 16 字节裸 UUID + 分片体，仅用于流式安装包传输。
//!   分片体格式由 begin 的 framing 决定：seq=[4B seq BE][1B flags][chunk]（bit0=FIN），
//!   raw=直接归档字节（单帧）。本模块只负责剥 UUID，分片解析在 install_stream::feed。

use crate::proto::Envelope;

/// 单条文本帧最大字节数。超过即视为非法帧（防止超长 JSON 打爆内存）。
pub const MAX_TEXT_FRAME_BYTES: usize = 2 * 1024 * 1024;

/// 顶层包装：Envelope 控制/业务帧。
pub const FRAME_EVENT: &str = "event";
/// 顶层包装：原始 OneBot v11 帧。
pub const FRAME_OB11: &str = "onebot:v11";

/// 解析文本帧顶层包装，返回 (type, data)。
/// 顶层只要能取到 `type` 与 `data` 即可；data 的语义由调用方按 type 决定。
pub fn parse_frame(text: &str) -> Result<(String, serde_json::Value), serde_json::Error> {
    let v: serde_json::Value = serde_json::from_str(text.trim())?;
    let kind = v
        .get("type")
        .and_then(|t| t.as_str())
        .unwrap_or_default()
        .to_string();
    let data = v.get("data").cloned().unwrap_or(serde_json::Value::Null);
    Ok((kind, data))
}

/// 把 Envelope 包成 `{"type":"event","data":<envelope>}` 文本帧。
pub fn wrap_envelope(env: &Envelope) -> Result<String, serde_json::Error> {
    let data = serde_json::to_value(env)?;
    Ok(serde_json::to_string(&serde_json::json!({
        "type": FRAME_EVENT,
        "data": data,
    }))?)
}

/// 把原始 OB11 帧包成 `{"type":"onebot:v11","data":<frame>}` 文本帧。
pub fn wrap_ob11(frame: &serde_json::Value) -> Result<String, serde_json::Error> {
    Ok(serde_json::to_string(&serde_json::json!({
        "type": FRAME_OB11,
        "data": frame,
    }))?)
}

/// 文本帧是否超过上限。
pub fn text_too_large(text: &str) -> bool {
    text.len() > MAX_TEXT_FRAME_BYTES
}

/// 拆出二进制帧头部的 16 字节裸 UUID 与后续分片体。
/// 分片体的 seq/flags/chunk 解析见 install_stream::feed；帧不足 16 字节返回 None。
pub fn split_install_binary(frame: &[u8]) -> Option<([u8; 16], &[u8])> {
    if frame.len() < 16 {
        return None;
    }
    let mut id = [0u8; 16];
    id.copy_from_slice(&frame[..16]);
    Some((id, &frame[16..]))
}
