//! WebUI 示例插件（Wasm 版）：保持占位功能——响应 /hello 指令回一句、
//! 收到任意消息不主动打扰；并声明 http 根路由（由宿主按 wasi:http 分派）。
//!
//! 编译：cargo build --target wasm32-wasip2 --release
//! 产物：target/wasm32-wasip2/release/webui.wasm -> 安装为 <plugins_dir>/webui/plugin.wasm
//!
//! 与旧（子进程）版差异：不再自开 HTTP 服务、不再走万能 socket；
//! HTTP 由宿主收，经 wasi:http/incoming-handler 调进本 wasm；控制走 host_* 函数。

use mlbot_plugin_sdk as sdk;
use sdk::{plugin_bus_handler, plugin_events, plugin_main};

const BODY: &str = "<h1>Hello MLBot!</h1>";

// 回调名不要叫 `main`：bin crate 里 `fn main` 会被当成程序入口（须返回
// Termination），与插件回调签名 `fn(String)->i32` 冲突（E0277）。
// 回调改名为 `entry`，由 plugin_main! 生成 plugin_main 导出转调它。
plugin_main!(entry);

// wasi bin 需要一个入口占位；插件实际由宿主调用导出函数驱动，此 main 不会被调用。
fn main() {}

fn entry(_cmdline: String) -> i32 {
    // 声明式订阅：注册 hello 指令 + 监听消息 + 声明 http 根路由。不传插件 id。
    let decl = sdk::RegisterDecl {
        commands: vec!["hello".into()],
        listen_message: false,
        listen_log: Some(sdk::LogListen { scope: "framework".into(), plugin_id: None }),
        http_routes: vec![sdk::RouteDecl {
            path: "/".into(),
            kind: "root".into(),
            mode: "normal".into(),
        }],
        ws_routes: vec![],
    };
    let r = sdk::register(&decl);
    sdk::log("INFO", &format!("webui(wasm) registered: {r}"));
    0
}

plugin_events! {
    command |c: InCommand| {
        // /hello -> 回一句 + 回显参数
        let who = if c.argc() > 1 { c.arg_text(1) } else { "world".into() };
        sdk::send_text(&c.umo, &format!("Hello {who}! (wasm webui)"));
    }
    message |m: InMessage| {
        // 监听打开时：把收到的文本原样回显（默认关闭，避免刷屏）
        if let Some(t) = m.message_str.filter(|s| !s.trim().is_empty()) {
            sdk::log("DEBUG", &format!("recv: {t}"));
        }
    }
    log |v: serde_json::Value| {
        // 监听框架日志：这里可以做转发/告警；示例仅计数由宿主完成
        let _ = v;
    }
}

plugin_bus_handler!(on_bus);
fn on_bus(v: serde_json::Value) {
    sdk::log("DEBUG", &format!("bus: {v}"));
}

// ---- wasi:http/incoming-handler：根路由返回 Hello MLBot ----
// 实验期最小实现：用 wasi:cli 无法直接应答 HTTP；真正 HTTP 应答需实现
// wasi:http/incoming-handler 的 handle 导出。这里给出占位标记，待宿主侧接好
// wasi:http 后补全（届时删掉此注释并实现导出）。
pub const HTTP_BODY: &str = BODY;
