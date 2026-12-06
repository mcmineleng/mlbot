//! 指令分发：从 OneBot v11（OB11）消息事件里提取纯文本，识别前缀指令。
//! 内置 /id（返回 UID/GID）、/help（列出指令）；其余指令若被插件注册则转发给插件。

use serde_json::Value;

use crate::bus::Bus;
use crate::proto::{ActionCall, Envelope, EventDeliver};

/// 从 OB11 事件里尽力提取消息段中的纯文本（message 可能是 string 或 segment 数组）。
pub fn extract_text(payload: &Value) -> String {
    let msg = payload.get("message");
    match msg {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|seg| {
                if seg.get("type").and_then(|t| t.as_str()) == Some("text") {
                    seg.get("data")?.get("text")?.as_str().map(|s| s.to_string())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

/// 从事件里取 user_id / group_id（OB11：顶层字段）。
fn ids_of(payload: &Value) -> (Option<String>, Option<String>) {
    let uid = payload.get("user_id");
    let gid = payload.get("group_id");
    (
        uid.and_then(|v| v.as_str().map(|s| s.to_string())).or_else(|| uid.and_then(|v| v.as_i64().map(|n| n.to_string()))),
        gid.and_then(|v| v.as_str().map(|s| s.to_string())).or_else(|| gid.and_then(|v| v.as_i64().map(|n| n.to_string()))),
    )
}

/// 处理一条事件：命中内置指令则直接回 action；命中插件指令则转发；否则忽略。
pub async fn dispatch(bus: &Bus, prefix: &str, ev: &EventDeliver) {
    // 只处理消息类事件
    let typ = ev.payload.get("post_type").and_then(|v| v.as_str()).unwrap_or("");
    if typ != "message" {
        return;
    }
    let text = extract_text(&ev.payload);
    let text = text.trim();
    if !text.starts_with(prefix) {
        return;
    }
    let body = &text[prefix.len()..];
    let (cmd, _args) = body.split_once(' ').unwrap_or((body, ""));
    let cmd = cmd.trim().to_lowercase();
    if cmd.is_empty() {
        return;
    }

    let (uid, gid) = ids_of(&ev.payload);
    let reply_target = build_target(&ev.payload);

    match cmd.as_str() {
        "id" => {
            let u = uid.clone().unwrap_or_else(|| "<unknown>".into());
            let text = match gid {
                Some(g) => format!("UID={u}  GID={g}"),
                None => format!("UID={u}"),
            };
            send_text(bus, &reply_target, &text).await;
        }
        "help" => {
            let mut cmds = vec!["id", "help"];
            for (c, _owner) in bus.snapshot_commands() {
                cmds.push(Box::leak(c.into_boxed_str()) as &str);
            }
            cmds.sort_unstable();
            let text = format!("可用指令（前缀 {}）: {}", prefix, cmds.join(", "));
            send_text(bus, &reply_target, &text).await;
        }
        other => {
            // 转发给注册了该指令的插件
            if let Some(owner) = bus.lookup_command(other) {
                let env = Envelope::Event(ev.clone());
                let _ = bus.send_to(&owner, env).await;
            }
        }
    }
}

/// 构造 send_msg action 的 params（OB11：message_type/group_id/user_id）。
fn build_target(payload: &Value) -> Value {
    let mt = payload.get("message_type").and_then(|m| m.as_str()).unwrap_or("private");
    let mut m = serde_json::Map::new();
    m.insert("message_type".into(), Value::String(mt.into()));
    if let Some(gid) = payload.get("group_id") {
        m.insert("group_id".into(), gid.clone());
    }
    if let Some(uid) = payload.get("user_id") {
        m.insert("user_id".into(), uid.clone());
    }
    Value::Object(m)
}

async fn send_text(bus: &Bus, target: &Value, text: &str) {
    let mut params = target.as_object().cloned().unwrap_or_default();
    params.insert(
        "message".into(),
        Value::Array(vec![serde_json::json!({ "type": "text", "data": { "text": text } })]),
    );
    let action = ActionCall {
        r#type: "action".into(),
        id: Envelope::new_id(),
        action: "send_msg".into(),
        params: Value::Object(params),
        platform: None,
    };
    // 交给任一已注册适配器处理（广播由 main 的 action 路由完成）
    bus.emit_action(action).await;
}
