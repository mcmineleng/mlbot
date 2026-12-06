//! mlbot 主进程：读配置 -> 监听万能 socket / HTTP -> 启动插件 -> 等退出。
//! 一切皆 OneBot v11（OB11）；适配器、插件均为独立进程，通过 MLBOT_SOCKET 注册通信。

mod bus;
mod codec;
mod config;
mod dispatch;
mod http;
pub(crate) mod log;
mod net;
mod ob11;
mod plugin;
mod proto;
mod server;
mod ws;

use std::sync::Arc;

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

fn main() {
    let flags = Flags::parse();
    hide_ctrl_c_echo();
    log::init(flags.json, flags.json_log, log_use_color(), log::level_from_env());
    // 任何 panic 也按同样格式输出（JSON / 文本都支持）。
    log::install_panic_hook();
    if let Err(e) = run(flags) {
        // 启动/运行期任何错误（含 TCP/UDS 绑定失败、配置错误等）都走日志通道，而不是裸打 stderr。
        log::emit(log::Ev::Fatal { reason: e.to_string() });
        std::process::exit(1);
    }
}

#[tokio::main]
async fn run(_flags: Flags) -> anyhow::Result<()> {

    let cfg = Arc::new(config::Config::load()?);
    // 传给插件的 MLBOT_SOCKET 环境变量
    std::env::set_var("MLBOT_SOCKET", &cfg.mlbot_socket);
    log::emit(log::Ev::Boot {
        mlbot_socket: cfg.mlbot_socket.clone(),
        plugins_dir: cfg.plugins_dir.display().to_string(),
    });

    let bus = bus::Bus::new();
    bus.set_command_prefix(cfg.command_prefix.clone());

    // 万能 socket（可多绑）
    for se in &cfg.event {
        let bus = bus.clone();
        let se = se.clone();
        tokio::spawn(async move {
            if let Err(e) = server::serve(&se, bus).await {
                log::emit(log::Ev::UniversalListenFailed {
                    uri: se.as_socket_str(),
                    reason: e.to_string(),
                });
            }
        });
    }

    // HTTP/WS 入口（可多绑；同一入口同时承载 WS 转发）
    for se in &cfg.http {
        let bus = bus.clone();
        let se = se.clone();
        tokio::spawn(async move {
            if let Err(e) = http::serve(&se, bus).await {
                log::emit(log::Ev::HttpListenFailed {
                    uri: se.as_socket_str(),
                    reason: e.to_string(),
                });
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
                log::emit(log::Ev::AdapterStartFailed {
                    kind: if spec.role == config::AdapterRole::Server { "反向WS".into() } else { "正向WS".into() },
                    uri: spec.uri_full.clone(),
                    reason: e.to_string(),
                });
            }
        });
    }

    // 启动插件进程
    let pm = plugin::PluginManager::new(cfg.mlbot_socket.clone(), cfg.exit_signal.clone(), cfg.exit_timeout_secs, cfg.plugin_shell.clone());
    pm.start_all(&cfg.base_dir, &cfg.plugins_dir).await?;

    // 等待退出信号
    shutdown_signal().await;
    log::emit(log::Ev::ShutdownSignal);
    pm.shutdown_all().await;
    Ok(())
}

/// stdin 是 TTY 时清掉 termios 的 ECHOCTL：按 Ctrl+C 不再向终端回显 `^C`。
/// 保留 ISIG，Ctrl+C 仍正常产生 SIGINT 触发优雅退出；退出时恢复原终端设置。
/// 非 TTY（管道/重定向）取不到属性时直接返回，不做任何事。
#[cfg(unix)]
fn hide_ctrl_c_echo() {
    use std::os::unix::io::AsRawFd;
    let fd = std::io::stdin().as_raw_fd();
    unsafe {
        let mut termios: libc::termios = std::mem::zeroed();
        if libc::tcgetattr(fd, &mut termios) != 0 {
            return;
        }
        let orig = termios;
        termios.c_lflag &= !libc::ECHOCTL; // 关控制字符回显，保留 ISIG
        if libc::tcsetattr(fd, libc::TCSANOW, &termios) == 0 {
            ORIG_TERMIOS.lock().unwrap().replace(orig);
            libc::atexit(restore_termios);
        }
    }
}

#[cfg(unix)]
static ORIG_TERMIOS: std::sync::Mutex<Option<libc::termios>> = std::sync::Mutex::new(None);

#[cfg(unix)]
extern "C" fn restore_termios() {
    unsafe {
        if let Some(orig) = ORIG_TERMIOS.lock().unwrap().as_ref() {
            let _ = libc::tcsetattr(0, libc::TCSANOW, orig);
        }
    }
}

#[cfg(not(unix))]
fn hide_ctrl_c_echo() {}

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
