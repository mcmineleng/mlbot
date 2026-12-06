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

use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

/// 是否给日志上色。规则：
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(log_use_color())
                .with_writer(std::io::stderr),
        )
        .init();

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
