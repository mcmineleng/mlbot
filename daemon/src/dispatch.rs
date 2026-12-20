//! 指令分发：从 OneBot v11（OB11）消息事件里提取纯文本，按「真 shell」风格解析 command。
//!
//! event 通道只是事件与控制通道，不向插件下发任何消息/事件通知；
//! 一切消息与命令都走 OB11 聚合链路（bus::broadcast_ob11），command 差异化也在那里完成。
//! 这里只保留框架内置指令的执行：/id（返回 UID/GID）、/commands（列指令->插件）、
//! /help、/help <插件id>（读 manifest）。命中已注册插件指令时以插件优先，不执行内置逻辑。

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
                    seg.get("data")?
                        .get("text")?
                        .as_str()
                        .map(|s| s.to_string())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

/// 真 shell 风格的微型分词：空白切分，支持单/双引号包裹与反斜杠转义。
/// 不执行命令、不做变量展开；仅产出参数数组。未闭合引号按到末尾处理。
pub fn shell_split(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut has_token = false;
    let mut chars = input.chars().peekable();
    let mut quote: Option<char> = None;

    while let Some(c) = chars.next() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                } else if c == '\\' && q == '"' {
                    // 双引号内：反斜杠转义下一个字符
                    if let Some(n) = chars.next() {
                        cur.push(n);
                    }
                } else {
                    cur.push(c);
                }
            }
            None => {
                if c == '\'' || c == '"' {
                    quote = Some(c);
                    has_token = true;
                } else if c == '\\' {
                    has_token = true;
                    if let Some(n) = chars.next() {
                        cur.push(n);
                    }
                } else if c.is_whitespace() {
                    if has_token {
                        tokens.push(std::mem::take(&mut cur));
                        has_token = false;
                    }
                } else {
                    cur.push(c);
                    has_token = true;
                }
            }
        }
    }
    if has_token {
        tokens.push(cur);
    }
    tokens
}

/// 从事件里取 user_id / group_id（OB11：顶层字段）。
fn ids_of(payload: &Value) -> (Option<String>, Option<String>) {
    let uid = payload.get("user_id");
    let gid = payload.get("group_id");
    (
        uid.and_then(|v| v.as_str().map(|s| s.to_string()))
            .or_else(|| uid.and_then(|v| v.as_i64().map(|n| n.to_string()))),
        gid.and_then(|v| v.as_str().map(|s| s.to_string()))
            .or_else(|| gid.and_then(|v| v.as_i64().map(|n| n.to_string()))),
    )
}

/// 处理一条事件：event 通道不下发任何通知，这里只执行框架内置指令
/// （结果经 action 回适配器）。消息与命令的下发全部走 OB11 聚合链路。
/// 每条消息只触发一次内置指令处理（不随插件数量重复）。
pub async fn dispatch(bus: &Bus, prefix: &str, ev: &EventDeliver) {
    // 解析前缀指令与 command 数组
    let text = extract_text(&ev.payload);
    let text = text.trim();
    let is_command = !prefix.is_empty() && text.starts_with(prefix);
    let mut cmd_name = String::new();
    let mut args: Vec<String> = Vec::new();

    if is_command {
        let body = &text[prefix.len()..];
        let tokens = shell_split(body);
        if let Some(first) = tokens.first() {
            cmd_name = first.trim().to_lowercase();
            // args 为除指令名外的部分，供内置 /help 使用
            args = tokens.iter().skip(1).cloned().collect();
        }
    }

    // 判定 owner：仅注册过的插件指令才算命中，命中时以插件优先，跳过内置逻辑
    let owner = if cmd_name.is_empty() {
        None
    } else {
        bus.lookup_command(&cmd_name)
    };

    let has_builtin = matches!(cmd_name.as_str(), "id" | "help" | "commands");

    // 执行内置指令（只执行一次），仅在命中前缀且未被插件注册的指令名上生效。
    // 若插件强制注册了内置同名指令，则以插件优先，不执行内置逻辑。
    if is_command && !cmd_name.is_empty() && owner.is_none() && has_builtin {
        let (uid, gid) = ids_of(&ev.payload);
        let reply_target = build_target(&ev.payload);
        match cmd_name.as_str() {
            "id" => {
                let u = uid.clone().unwrap_or_else(|| "<unknown>".into());
                let text = match gid {
                    Some(g) => format!("UID={u}  GID={g}"),
                    None => format!("UID={u}"),
                };
                send_text(bus, &reply_target, &text).await;
            }
            "commands" => {
                let cmds = bus.snapshot_commands();
                let mut lines: Vec<String> = cmds
                    .iter()
                    .map(|(c, p)| format!("{prefix}{c} -> {p}"))
                    .collect();
                lines.sort_unstable();
                let body = if lines.is_empty() {
                    "（暂无已注册指令）".to_string()
                } else {
                    lines.join("\n")
                };
                send_text(bus, &reply_target, &format!("已注册指令：\n{body}")).await;
            }
            "help" => {
                let text = match args.first() {
                    Some(plugin_id) => {
                        let help = bus
                            .paths()
                            .and_then(|(base, plugins)| {
                                crate::config::Manifest::help_for(&plugins, &base, plugin_id)
                            })
                            .unwrap_or_else(|| format!("插件 {plugin_id} 未找到帮助信息"));
                        format!("[{plugin_id}] {help}")
                    }
                    None => {
                        let mut names: Vec<String> = bus
                            .snapshot_commands()
                            .into_keys()
                            .map(|c| format!("{prefix}{c}"))
                            .collect();
                        names.push(format!("{prefix}id"));
                        names.push(format!("{prefix}commands"));
                        names.push(format!("{prefix}help"));
                        names.sort_unstable();
                        format!("可用指令：{}", names.join(", "))
                    }
                };
                send_text(bus, &reply_target, &text).await;
            }
            _ => {}
        }
    }
}

/// 构造 send_msg action 的 params（OB11：message_type/group_id/user_id）。
fn build_target(payload: &Value) -> Value {
    let mt = payload
        .get("message_type")
        .and_then(|m| m.as_str())
        .unwrap_or("private");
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
        Value::Array(vec![
            serde_json::json!({ "type": "text", "data": { "text": text } }),
        ]),
    );
    let action = ActionCall {
        r#type: "action".into(),
        id: Envelope::new_id(),
        action: "send_msg".into(),
        params: Value::Object(params),
        platform: None,
    };
    bus.emit_action(action).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shell_basic() {
        assert_eq!(shell_split("echo hello world"), vec!["echo", "hello", "world"]);
    }

    #[test]
    fn shell_quotes() {
        assert_eq!(
            shell_split("cmd 'a b' \"c d\""),
            vec!["cmd", "a b", "c d"]
        );
    }

    #[test]
    fn shell_escape() {
        assert_eq!(shell_split("cmd a\\ b \"x\\\"y\""), vec!["cmd", "a b", "x\"y"]);
    }

    #[test]
    fn shell_empty() {
        assert!(shell_split("   ").is_empty());
    }
}
