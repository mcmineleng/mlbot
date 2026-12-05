//! mlbot 主进程：读配置 -> 监听万能 socket / HTTP -> 启动插件 -> 等退出。
//! 一切皆 OneBot v12；适配器、插件均为独立进程，通过 MLBOT_SOCKET 注册通信。

mod bus;
mod codec;
mod config;
mod dispatch;
mod http;
mod net;
mod ob12;
mod plugin;
mod proto;
mod server;
mod ws;

use std::sync::Arc;

use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(tracing_subscriber::fmt::layer())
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

    // 反向 OneBot v12 WS（适配器主动连入）。当前仅 TCP 形态直接交给 walle-core；
    // UDS/FD 形态需先自行监听再 upgrade（见 ob12.rs 注释）。
    for se in &cfg.adapter {
        if !matches!(se.ep, config::Endpoint::Tcp { .. }) {
            tracing::warn!("适配器入口 {} 非 TCP：walle-core 反向 WS 仅支持 TCP，已跳过", se.as_socket_str());
            continue;
        }
        let bus = bus.clone();
        let se = se.clone();
        tokio::spawn(async move {
            if let Err(e) = ob12::run_reverse_ws(bus, &se).await {
                tracing::error!("适配器 WS {} 失败: {}", se.as_socket_str(), e);
            }
        });
    }

    // 启动插件进程
    let pm = plugin::PluginManager::new(cfg.mlbot_socket.clone(), cfg.exit_signal.clone(), cfg.exit_timeout_secs);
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
