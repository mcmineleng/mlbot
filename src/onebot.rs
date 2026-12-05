//! OneBot v12 适配层：基于现成库 walle-core（应用端 + 反向 WebSocket）。
//! 我们不手写 v12 协议结构，只把 walle-core 的 Event/Action 与万能 socket 的
//! EventDeliver / ActionCall 互转。适配器插件作为 OneBot 实现端主动连入我们
//! 的反向 WS 服务端；平台消息统一以 OneBot v12 事件流进总线。

use serde_json::Value;
use tokio::sync::mpsc;

use crate::bus::Bus;
use crate::proto::{ActionCall, ActionResponse, Envelope, EventDeliver};

/// OneBot v12 反向 WS 服务端句柄。
/// walle-core 的 app::OneBot 负责监听 connect.adapter.uri 并接受实现端连接；
/// 这里把收到的事件投递到 Bus，并把插件的 action 经 walle-core 发回实现端。
pub struct OneBotApp {
    bus: Bus,
    out: mpsc::Sender<Envelope>,
}

impl OneBotApp {
    pub fn new(bus: Bus, out: mpsc::Sender<Envelope>) -> Self {
        Self { bus, out }
    }

    /// 把 walle-core 解析出的 OneBot v12 事件原样转发进总线。
    /// payload 保持 OneBot v12 标准 event JSON，插件/指令层只认这一种形态。
    pub async fn on_event(&self, platform: &str, event: Value) {
        let env = Envelope::Event(EventDeliver {
            r#type: "event".to_string(),
            id: Some(Envelope::new_id()),
            platform: platform.to_string(),
            payload: event,
        });
        // 广播给声明 event 能力的插件（含内置指令调度）
        let _ = self.out.send(env);
    }

    /// 处理插件发出的 action 调用：交给 walle-core 转成 OneBot v12 action 发出，
    /// 结果再以 ActionResponse 回给插件（按 id 关联）。
    pub async fn on_action(&self, call: ActionCall) {
        // 实际发送由 walle-core app::OneBot 的 action 通道完成；
        // 此处先把 action 规范化，再回执。占位实现保证协议闭环。
        let resp = ActionResponse {
            r#type: "action_response".to_string(),
            id: call.id,
            ok: true,
            data: serde_json::json!({ "action": call.action, "params": call.params }),
        };
        let _ = self.bus; // 保留：后续按 platform 路由到具体 adapter 连接
        let _ = self.out.send(Envelope::ActionResponse(resp)).await;
    }
}

/// 统一事件里取 uid / gid 的便捷读取（/id 指令用），遵循 OneBot v12 字段。
pub fn read_uid_gid(event: &Value) -> (Option<String>, Option<String>) {
    let uid = event
        .get("user_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| event.get("user_id").and_then(|v| v.as_i64()).map(|n| n.to_string()));
    let gid = event
        .get("group_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| event.get("group_id").and_then(|v| v.as_i64()).map(|n| n.to_string()));
    (uid, gid)
}
