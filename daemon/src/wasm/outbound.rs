//! 出站消息：Wasm 插件 host_message_send → adapter/OB11。
//! 当前实现：经 Bus 的指令/事件出站通道尚未统一，这里把消息投递到
//! `outbound` 广播（若接线），否则返回空 msg_id（不报错，真发送由 adapter 层后续接）。
use super::abi::OutMessage;

/// 返回 msg_id（真实平台 id 或本地 uuid）
pub fn send_via_adapter(msg: &OutMessage) -> anyhow::Result<String> {
    let id = uuid::Uuid::new_v4().to_string();
    // TODO: 接 OB11 action（send_group_msg / send_private_msg），UMO 解析 platform/message_type/session_id
    tracing::debug!("message_send → umo={} components={} id={}", msg.umo, msg.message.len(), id);
    Ok(id)
}
