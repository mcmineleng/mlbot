//! mlbot 主进程：读配置 -> 监听万能 socket / HTTP -> 启动插件 -> 等退出。
//! 一切皆 OneBot v11（OB11）；适配器、插件均为独立进程，通过 MLBOT_SOCKET 注册通信。

mod bus;
mod codec;
mod config;
mod dispatch;
mod arch;
mod http;
pub(crate) mod install;
pub(crate) mod log;
mod net;
mod ob11;
mod plugin;
mod pluginsock;
mod proto;
mod server;
mod ws;

use pluginsock::PluginSockAlloc;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;

/// 命令行开关（解析自 std::env::args，不引第三方 clap）。
struct Flags {
    /// --json：往 stdout 写 JSON 行日志，且不往 stderr 写文本日志。
    json: bool,
    /// --json-log：配合 --json 使用，两边都写（stdout JSON + stderr 文本）。
    json_log: bool,
    install_zip: Option<std::path::PathBuf>,
    install_into: Option<std::path::PathBuf>,
}

impl Flags {
    fn parse() -> Self {
        let mut f = Flags { json: false, json_log: false, install_zip: None, install_into: None };
        let mut it = std::env::args().skip(1);
        while let Some(a) = it.next() {
            match a.as_str() {
                "--json" => f.json = true,
                "--json-log" => f.json_log = true,
                "install" => f.install_zip = it.next().map(std::path::PathBuf::from),
                "--into" => f.install_into = it.next().map(std::path::PathBuf::from),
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
    if let Some(zip) = flags.install_zip.clone() {
        let cfg = config::Config::load().unwrap_or_default();
        let opts = install::InstallOpts { zip, into: flags.install_into.clone() };
        match install::run(opts, &cfg.plugins_dir).await {
            Ok(dir) => {
                println!("{}", dir.display());
                std::process::exit(0);
            }
            Err(e) => {
                eprintln!("安装失败: {e:#}");
                std::process::exit(1);
            }
        }
    }
    log::init(flags.json, flags.json_log, log_use_color(), log::level_from_env());
    // 任何 panic 也按同样格式输出（JSON / 文本都支持）。
    log::install_panic_hook();
    if let Err(e) = run(flags) {
        // 启动/运行期任何错误（含 TCP/UDS 绑定失败、配置错误等）都走日志通道，而不是裸打 stderr。
        log::emit(log::Ev::Fatal { reason: e.to_string() });
        std::process::exit(1);
    }
}

/// 一个被托管的监听端点：cancel_tx drop 即触发对应 serve 任务收尾（关连接+解绑）。
struct Managed {
    _cancel: oneshot::Sender<()>,
    _task: tokio::task::JoinHandle<()>,
}

/// 监听端点集合，按 URI 去重。SIGHUP 重载时做 diff：
/// 相同的保留不动；新增的绑定；消失的关连接并解绑。
struct ListenerSet {
    event: HashMap<String, Managed>,
    http: HashMap<String, Managed>,
}

impl ListenerSet {
    fn new() -> Self {
        Self { event: HashMap::new(), http: HashMap::new() }
    }

    /// 依据新配置 reconcile：返回 (新增事件端点数, 新增HTTP端点数, 移除数)。
    fn reconcile(&mut self, cfg: &config::Config, bus: &bus::Bus) -> (usize, usize, usize) {
        let mut added_ev = 0usize;
        let mut added_http = 0usize;
        let mut removed = 0usize;

        // ---- 框架通信 Socket ----
        let want_ev: HashMap<String, config::SchemeEndpoint> =
            cfg.event.iter().map(|se| (se.as_socket_str(), se.clone())).collect();
        // 移除：旧有新无
        let gone_ev: Vec<String> = self.event.keys().filter(|k| !want_ev.contains_key(*k)).cloned().collect();
        for uri in gone_ev {
            if let Some(m) = self.event.remove(&uri) {
                drop(m._cancel); // 触发 serve 收尾
                m._task.abort();
                removed += 1;
            }
        }
        // 新增/保持：新有旧无才绑定
        for (uri, se) in &want_ev {
            if self.event.contains_key(uri) {
                continue;
            }
            let bus = bus.clone();
            let se = se.clone();
            let (tx, rx) = oneshot::channel();
            let conns: Arc<Mutex<Vec<tokio::task::AbortHandle>>> = Arc::new(Mutex::new(Vec::new()));
            let plugin_sock_dir = cfg.plugin_sock_dir.clone();
            let task = tokio::spawn(async move {
                if let Err(e) = server::serve(&se, bus, rx, conns, PluginSockAlloc::new(plugin_sock_dir)).await {
                    log::emit(log::Ev::UniversalListenFailed { uri: se.as_socket_str(), reason: e.to_string() });
                }
            });
            self.event.insert(uri.clone(), Managed { _cancel: tx, _task: task });
            added_ev += 1;
        }

        // ---- HTTP / WS ----
        let want_http: HashMap<String, config::SchemeEndpoint> =
            cfg.http.iter().map(|se| (se.as_socket_str(), se.clone())).collect();
        let gone_http: Vec<String> = self.http.keys().filter(|k| !want_http.contains_key(*k)).cloned().collect();
        for uri in gone_http {
            if let Some(m) = self.http.remove(&uri) {
                drop(m._cancel);
                m._task.abort();
                removed += 1;
            }
        }
        for (uri, se) in &want_http {
            if self.http.contains_key(uri) {
                continue;
            }
            let bus = bus.clone();
            let se = se.clone();
            let (tx, rx) = oneshot::channel();
            let conns: Arc<Mutex<Vec<tokio::task::AbortHandle>>> = Arc::new(Mutex::new(Vec::new()));
            let plugin_sock_dir = cfg.plugin_sock_dir.clone();
            let task = tokio::spawn(async move {
                if let Err(e) = http::serve(&se, bus, rx, conns, PluginSockAlloc::new(plugin_sock_dir)).await {
                    log::emit(log::Ev::HttpListenFailed { uri: se.as_socket_str(), reason: e.to_string() });
                }
            });
            self.http.insert(uri.clone(), Managed { _cancel: tx, _task: task });
            added_http += 1;
        }

        (added_ev, added_http, removed)
    }

    /// 退出时关闭所有监听（关连接 + 解绑）。
    fn close_all(self) {
        for (_, m) in self.event.into_iter().chain(self.http.into_iter()) {
            drop(m._cancel);
            m._task.abort();
        }
    }
}

#[tokio::main]
async fn run(_flags: Flags) -> anyhow::Result<()> {

    let mut cfg = config::Config::load()?;
    apply_cfg_side_effects(&cfg);
    log::emit(log::Ev::Boot {
        mlbot_socket: cfg.mlbot_socket.clone(),
        plugins_dir: cfg.plugins_dir.display().to_string(),
    });

    let bus = bus::Bus::new();
    bus.set_command_prefix(cfg.command_prefix.clone());

    // 首次绑定监听端点
    let mut listeners = ListenerSet::new();
    listeners.reconcile(&cfg, &bus);

    // OneBot v11 适配器：type=server 反向 WS（监听，可被多适配器连入）；
    // type=client 正向 WS（主动连出）。uri 必须含应用层协议头，日志打完整 uri。
    // 注：适配器生命周期不纳入 SIGHUP 热重载范围。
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

    // 主循环：等退出信号 or SIGHUP 热重载
    loop {
        match wait_signal().await {
            Signal::Shutdown => {
                log::emit(log::Ev::ShutdownSignal);
                listeners.close_all();
                pm.shutdown_all().await;
                return Ok(());
            }
            Signal::Reload => {
                match config::Config::load() {
                    Ok(new_cfg) => {
                        let (a_ev, a_http, removed) = listeners.reconcile(&new_cfg, &bus);
                        apply_cfg_side_effects(&new_cfg);
                        bus.set_command_prefix(new_cfg.command_prefix.clone());
                        cfg = new_cfg;
                        log::emit(log::Ev::Reload {
                            reason: format!("事件端点 +{a_ev}，HTTP 端点 +{a_http}，移除 {removed}；前缀已更新"),
                        });
                    }
                    Err(e) => {
                        log::emit(log::Ev::ReloadFailed { reason: e.to_string() });
                    }
                }
            }
        }
    }
}

/// 配置加载后需要同步到进程环境的副作用（目前仅 MLBOT_SOCKET 给插件继承）。
fn apply_cfg_side_effects(cfg: &config::Config) {
    std::env::set_var("MLBOT_SOCKET", &cfg.mlbot_socket);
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

enum Signal { Shutdown, Reload }

#[cfg(unix)]
async fn wait_signal() -> Signal {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("SIGTERM 注册失败");
    let mut hup = signal(SignalKind::hangup()).expect("SIGHUP 注册失败");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => Signal::Shutdown,
        _ = term.recv() => Signal::Shutdown,
        _ = hup.recv() => Signal::Reload,
    }
}

#[cfg(not(unix))]
async fn wait_signal() -> Signal {
    // Windows 没有 SIGHUP，只有 Ctrl+C 退出
    let _ = tokio::signal::ctrl_c().await;
    Signal::Shutdown
}
