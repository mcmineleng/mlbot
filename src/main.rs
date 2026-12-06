//! mlbot 主进程：读配置 -> 监听万能 socket / HTTP -> 启动插件 -> 等退出。
//! 一切皆 OneBot v11（OB11）；适配器、插件均为独立进程，通过 MLBOT_SOCKET 注册通信。

mod bus;
mod codec;
mod config;
mod dispatch;
mod http;
mod net;
mod ob11;
mod plugin;
mod proto;
mod server;
mod ws;

use std::sync::Arc;

use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::{registry::LookupSpan, util::SubscriberInitExt, EnvFilter};

/// 命令行开关（解析自 std::env::args，不引第三方 clap）。
struct Flags {
    /// --json：往 stdout 写 JSON 行日志，且不往 stderr 写文本日志。
    json: bool,
    /// --json-log：配合 --json 使用，两边都写（stdout JSON + stderr 文本）。
    json_log: bool,
}

impl Flags {
    fn parse() -> Self {
        let mut f = Flags { json: false, json_log: false };
        for a in std::env::args().skip(1) {
            match a.as_str() {
                "--json" => f.json = true,
                "--json-log" => f.json_log = true,
                _ => {}
            }
        }
        f
    }
}

/// 是否给文本日志上色。规则：
/// 1. 设了 COLOR_FORCE（无论值）→ 强制上色；
/// 2. 否则设了 MAKE_TERMERR（兼容 make 的标准工具变量，表示 stderr 视为终端）→ 上色；
/// 3. 否则只有 stderr 真的是 tty 才上色，管道/重定向到文件一律不上色。
fn log_use_color() -> bool {
    if std::env::var_os("COLOR_FORCE").is_some() {
        return true;
    }
    if std::env::var_os("MAKE_TERMERR").is_some() {
        return true;
    }
    #[cfg(unix)]
    {
        // SAFETY: STDERR_FILENO 是常量 2，isatty 对合法 fd 调用安全。
        unsafe { libc::isatty(libc::STDERR_FILENO) == 1 }
    }
    #[cfg(not(unix))]
    {
        false
    }
}

/// 由 SystemTime 生成与 tracing-fmt 一致的 UTC RFC3339 时间戳（微秒精度）。
fn iso_now() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = d.as_secs() as i64;
    let micros = d.subsec_micros();
    // civil-from-days：把自 epoch 起的天数换算成 年-月-日（UTC）。
    let days = secs.div_euclid(86400);
    let mut z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32; // [0, 146096)
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) as u32; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let mon = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = if mon <= 2 { y + 1 } else { y };
    let sod = secs.rem_euclid(86400);
    let h = sod / 3600;
    let m = (sod % 3600) / 60;
    let s = sod % 60;
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
        year, mon, day, h, m, s, micros
    )
}

/// 把 tracing 的 Level 映成小写字符串（info/warn/error/debug/trace）。
fn level_str(l: &Level) -> &'static str {
    match *l {
        Level::ERROR => "error",
        Level::WARN => "warn",
        Level::INFO => "info",
        Level::DEBUG => "debug",
        _ => "trace",
    }
}

/// JSON 日志层：把每条事件写成一行 JSON 到 stdout，形如
/// {"time":"...","level":"info","target":"mlbot::ob11","msg":"..."}
/// JSON 不上色（无色概念），字段值统一转义。
struct JsonLayer;

struct MsgVisitor {
    msg: String,
}
impl tracing::field::Visit for MsgVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if !self.msg.is_empty() {
            self.msg.push(' ');
        }
        if field.name() == "message" {
            // tracing 的 message 字段值本质是格式化好的字符串，Debug 会带外层引号，去掉它。
            let s = format!("{:?}", value);
            self.msg.push_str(s.trim_matches('"'));
        } else {
            self.msg.push_str(&format!("{}={:?}", field.name(), value));
        }
    }
}

impl<S> Layer<S> for JsonLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_event(&self, event: &Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        let meta = event.metadata();
        let mut v = MsgVisitor { msg: String::new() };
        event.record(&mut v);
        // 字段顺序固定为 time/level/target/msg；msg 交给 serde_json 转义引号/反斜杠等。
        let msg_json = serde_json::to_string(&v.msg).unwrap_or_else(|_| "\"\"".to_string());
        println!(
            "{{\"time\":\"{}\",\"level\":\"{}\",\"target\":\"{}\",\"msg\":{}}}",
            iso_now(),
            level_str(meta.level()),
            meta.target(),
            msg_json
        );
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let flags = Flags::parse();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    if flags.json {
        // --json：stdout 写 JSON；--json-log 时再叠一层 stderr 文本日志，两边都有。
        let registry = tracing_subscriber::registry()
            .with(filter.clone())
            .with(JsonLayer);
        if flags.json_log {
            registry
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_ansi(log_use_color())
                        .with_writer(std::io::stderr),
                )
                .init();
        } else {
            registry.init();
        }
    } else {
        // 默认：文本日志走 stderr，颜色判断不变。
        tracing_subscriber::registry()
            .with(filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(log_use_color())
                    .with_writer(std::io::stderr),
            )
            .init();
    }

    let cfg = Arc::new(config::Config::load()?);
    // 传给插件的 MLBOT_SOCKET 环境变量
    std::env::set_var("MLBOT_SOCKET", &cfg.mlbot_socket);
    tracing::info!(
        "mlbot 启动；MLBOT_SOCKET={}  插件目录={}",
        cfg.mlbot_socket,
        cfg.plugins_dir.display()
    );

    let bus = bus::Bus::new();

    // 万能 socket（可多绑）
    for se in &cfg.event {
        let bus = bus.clone();
        let se = se.clone();
        tokio::spawn(async move {
            if let Err(e) = server::serve(&se, bus).await {
                tracing::error!("万能 socket {} 监听失败: {}", se.as_socket_str(), e);
            }
        });
    }

    // HTTP/WS 入口（可多绑；同一入口同时承载 WS 转发）
    for se in &cfg.http {
        let bus = bus.clone();
        let se = se.clone();
        tokio::spawn(async move {
            if let Err(e) = http::serve(&se, bus).await {
                tracing::error!("HTTP {} 监听失败: {}", se.as_socket_str(), e);
            }
        });
    }

    // OneBot v11 适配器：type=server 反向 WS（监听，可被多适配器连入）；
    // type=client 正向 WS（主动连出）。uri 必须含应用层协议头，日志打完整 uri。
    for spec in &cfg.adapter {
        let bus = bus.clone();
        let spec = spec.clone();
        tokio::spawn(async move {
            if let Err(e) = ob11::run_adapter(bus.into(), &spec).await {
                tracing::error!("适配器 {} {} 失败: {}",
                    if spec.role == config::AdapterRole::Server { "反向WS" } else { "正向WS" },
                    spec.uri_full, e);
            }
        });
    }

    // 启动插件进程
    let pm = plugin::PluginManager::new(cfg.mlbot_socket.clone(), cfg.exit_signal.clone(), cfg.exit_timeout_secs, cfg.plugin_shell.clone());
    pm.start_all(&cfg.base_dir, &cfg.plugins_dir).await?;

    // 等待退出信号
    shutdown_signal().await;
    tracing::info!("收到退出信号，优雅关闭插件…");
    pm.shutdown_all().await;
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("SIGTERM 注册失败");
    let mut hup = signal(SignalKind::hangup()).expect("SIGHUP 注册失败");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = term.recv() => {},
        _ = hup.recv() => {},
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
