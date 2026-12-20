//! mlbot 主进程：读配置 -> 监听万能 socket / HTTP -> 启动插件 -> 等退出。
//! 一切皆 OneBot v11（OB11）；适配器、插件均为独立进程，通过 MLBOT_SOCKET 注册通信。

mod arch;
mod bus;
mod codec;
mod config;
mod dispatch;
mod http;
mod i18n;
pub(crate) mod install;
pub(crate) mod install_stream;
pub(crate) mod log;
mod logfmt;
mod net;
mod ob11;
mod plugin;
mod pluginsock;
mod proto;
mod server;
mod storage;
mod wasm;
mod ws;

/// build.rs 生成的构建信息 + i18n 语言清单常量（--version / --build-info 用）。
mod generated {
    include!(concat!(env!("OUT_DIR"), "/generated_locales.rs"));
}

use install_stream::{InstallLimits, InstallManager};
use pluginsock::PluginSockAlloc;
use server::CtlAction;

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
    config_file: Option<std::path::PathBuf>,
    /// --version / -V：打印 `name version (mode)` 后退出。
    /// 叠加 --json 时只输出 {name,version,mode} 三项 JSON。
    version: bool,
    /// --build-info：打印详细构建信息（人类可读多行）后退出。
    /// 叠加 --json 时输出全量 JSON。
    build_info: bool,
}

impl Flags {
    fn parse() -> Self {
        let mut f = Flags {
            json: false,
            json_log: false,
            install_zip: None,
            install_into: None,
            config_file: None,
            version: false,
            build_info: false,
        };
        let mut it = std::env::args().skip(1);
        while let Some(a) = it.next() {
            match a.as_str() {
                "--json" => f.json = true,
                "--json-log" => f.json_log = true,
                "install" => f.install_zip = it.next().map(std::path::PathBuf::from),
                "--into" => f.install_into = it.next().map(std::path::PathBuf::from),
                "--config" => f.config_file = it.next().map(std::path::PathBuf::from),
                "--version" | "-V" => f.version = true,
                "--build-info" => f.build_info = true,
                _ => {}
            }
        }
        f
    }
}

/// 构建模式：debug / release。
fn build_mode() -> &'static str {
    if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    }
}

/// --version：精简单行 `name version (mode)`。
fn print_version() {
    println!(
        "{} {} ({})",
        env!("CARGO_PKG_NAME"),
        env!("CARGO_PKG_VERSION"),
        build_mode()
    );
}

/// --version --json：只给 name/version/mode 三项。
fn print_version_json() {
    let json = serde_json::json!({
        "name": env!("CARGO_PKG_NAME"),
        "version": env!("CARGO_PKG_VERSION"),
        "mode": build_mode(),
    });
    println!("{json}");
}

/// --build-info：单行 `name version (mode,key=value,...)`（对齐 qxgettext 风格）。
/// mode 作为括号内首项（无 key），其余为逗号分隔的 key=value。
fn print_build_info() {
    let static_locales = generated::STATIC_LOCALES
        .iter()
        .map(|(n, _)| *n)
        .collect::<Vec<_>>()
        .join(", ");
    println!(
        "{} {} ({},rustc_version={},rustc_commit={},rustc_built_time={},target={},built_time={},commit={},dirty={},locales_static=[{}],locales_dynamic=[{}],locales_fallback=[{}])",
        env!("CARGO_PKG_NAME"),
        env!("CARGO_PKG_VERSION"),
        build_mode(),
        generated::BUILD_RUSTC_VERSION,
        generated::BUILD_RUSTC_COMMIT,
        generated::BUILD_RUSTC_BUILT_TIME,
        generated::BUILD_TARGET,
        generated::BUILD_TIME,
        generated::BUILD_COMMIT,
        generated::BUILD_DIRTY,
        static_locales,
        generated::DYNAMIC_LOCALES.join(", "),
        generated::FALLBACK_LIST.join(", "),
    );
}

/// --build-info --json：全量 JSON。
fn print_build_info_json() {
    let json = serde_json::json!({
        "name": env!("CARGO_PKG_NAME"),
        "version": env!("CARGO_PKG_VERSION"),
        "mode": build_mode(),
        "commit": generated::BUILD_COMMIT,
        "dirty": generated::BUILD_DIRTY,
        "target": generated::BUILD_TARGET,
        "build_time": generated::BUILD_TIME,
        "rustc_version": generated::BUILD_RUSTC_VERSION,
        "rustc_commit": generated::BUILD_RUSTC_COMMIT,
        "rustc_built_time": generated::BUILD_RUSTC_BUILT_TIME,
        "static_locales": generated::STATIC_LOCALES,
        "dynamic_locales": generated::DYNAMIC_LOCALES,
        "fallback_list": generated::FALLBACK_LIST,
    });
    println!("{json}");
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

#[tokio::main]
async fn main() {
    let flags = Flags::parse();
    if flags.build_info {
        if flags.json {
            print_build_info_json();
        } else {
            print_build_info();
        }
        std::process::exit(0);
    }
    if flags.version {
        if flags.json {
            print_version_json();
        } else {
            print_version();
        }
        std::process::exit(0);
    }
    hide_ctrl_c_echo();
    if let Some(zip) = flags.install_zip.clone() {
        let cfg = config::Config::load().unwrap_or_default();
        let opts = install::InstallOpts {
            zip,
            into: flags.install_into.clone(),
        };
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
    log::init(
        flags.json,
        flags.json_log,
        log_use_color(),
        log::level_from_env(),
    );
    // 任何 panic 也按同样格式输出（JSON / 文本都支持）。
    log::install_panic_hook();
    if let Err(e) = run(flags).await {
        // 启动/运行期任何错误（含 TCP/UDS 绑定失败、配置错误等）都走日志通道，而不是裸打 stderr。
        log::emit(log::Ev::Fatal {
            reason: e.to_string(),
        });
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
    /// 插件 UDS 就绪表：event serve 在这里登记 http_ready，http serve 在这里查表转发。
    /// 必须是同一个实例（PluginSockAlloc 内部是 Arc，clone 共享），否则插件登记的
    /// ready 记录查不到，请求一律 502。也随 ListenerSet 跨 SIGHUP reload 保持稳定。
    socks: PluginSockAlloc,
}

impl ListenerSet {
    fn new(socketdir: std::path::PathBuf) -> Self {
        Self {
            event: HashMap::new(),
            http: HashMap::new(),
            socks: PluginSockAlloc::new(socketdir),
        }
    }

    /// 依据新配置 reconcile：返回 (新增事件端点数, 新增HTTP端点数, 移除数)。
    /// 万能 socket 绑定失败直接返回 Err（由调用方冒泡到 main 退出进程）——
    /// 框架通信链路建立不起来就没有继续运行的意义。
    fn reconcile(
        &mut self,
        cfg: &config::Config,
        bus: &bus::Bus,
        install_mgr: &Arc<InstallManager>,
        pm: &plugin::PluginManager,
        ctl_tx: &tokio::sync::mpsc::Sender<CtlAction>,
    ) -> anyhow::Result<(usize, usize, usize)> {
        let mut added_ev = 0usize;
        let mut added_http = 0usize;
        let mut removed = 0usize;

        // ---- 框架通信 Socket ----
        let want_ev: HashMap<String, config::SchemeEndpoint> = cfg
            .event
            .iter()
            .map(|se| (se.as_socket_str(), se.clone()))
            .collect();
        // 移除：旧有新无
        let gone_ev: Vec<String> = self
            .event
            .keys()
            .filter(|k| !want_ev.contains_key(*k))
            .cloned()
            .collect();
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
            // 在启动/重载路径上同步绑定：失败即致命，冒泡退出进程，
            // 而不是丢进后台任务里只记一条日志然后主流程照常跑。
            let listener = crate::net::listen(&se.ep).map_err(|e| {
                anyhow::anyhow!("万能 socket {} 绑定失败: {}", uri, e)
            })?;
            let bus = bus.clone();
            let task_uri = uri.clone();
            let (tx, rx) = oneshot::channel();
            let conns: Arc<Mutex<Vec<tokio::task::AbortHandle>>> = Arc::new(Mutex::new(Vec::new()));
            let socks = self.socks.clone();
            let mlbot_socket = cfg.mlbot_socket.clone();
            let plugins_dir = cfg.plugins_dir.clone();
            let base_dir = cfg.base_dir.clone();
            let install_mgr = install_mgr.clone();
            let pm = pm.clone();
            let ctl_tx = ctl_tx.clone();
            let task = tokio::spawn(async move {
                // 这里的错误只可能是 accept 异常（绑定已在上面同步完成）。
                if let Err(e) = server::serve(
                    listener,
                    task_uri.clone(),
                    bus,
                    rx,
                    conns,
                    socks,
                    mlbot_socket,
                    plugins_dir,
                    base_dir,
                    install_mgr,
                    pm,
                    ctl_tx,
                )
                .await
                {
                    log::emit(log::Ev::UniversalListenFailed {
                        uri: task_uri,
                        reason: e.to_string(),
                    });
                }
            });
            self.event.insert(
                uri.clone(),
                Managed {
                    _cancel: tx,
                    _task: task,
                },
            );
            added_ev += 1;
        }

        // ---- HTTP / WS ----
        let want_http: HashMap<String, config::SchemeEndpoint> = cfg
            .http
            .iter()
            .map(|se| (se.as_socket_str(), se.clone()))
            .collect();
        let gone_http: Vec<String> = self
            .http
            .keys()
            .filter(|k| !want_http.contains_key(*k))
            .cloned()
            .collect();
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
            let socks = self.socks.clone();
            let task = tokio::spawn(async move {
                if let Err(e) = http::serve(&se, bus, rx, conns, socks).await {
                    log::emit(log::Ev::HttpListenFailed {
                        uri: se.as_socket_str(),
                        reason: e.to_string(),
                    });
                }
            });
            self.http.insert(
                uri.clone(),
                Managed {
                    _cancel: tx,
                    _task: task,
                },
            );
            added_http += 1;
        }

        Ok((added_ev, added_http, removed))
    }

    /// 退出时关闭所有监听（关连接 + 解绑）。
    fn close_all(self) {
        for (_, m) in self.event.into_iter().chain(self.http.into_iter()) {
            drop(m._cancel);
            m._task.abort();
        }
    }
}

async fn run(flags: Flags) -> anyhow::Result<()> {
    let cfg = if let Some(config_file) = flags.config_file {
        let _ = &config_file;
        config::Config::load()?
    } else {
        config::Config::load()?
    };
    // 文本日志模板在 Boot 日志之前生效，启动第一条日志就用用户格式。
    log::set_print_format(cfg.log_print.as_deref(), Some(&cfg.log_lang));
    // i18n：启动时只加载当前语言（配置目录 i18n/ + 各插件 i18n/），
    // en_US 兜底包不加载，等第一次缺 key 再惰性载入并缓存一小时。
    i18n::init(&cfg.base_dir, &cfg.plugins_dir, &cfg.i18n_lang);
    // 配置目录下的 data/kv_storage、data/plugins、cache 三个根目录。
    storage::ensure_dirs(&cfg.base_dir)?;
    // 解析期暂存的适配器 warn 现在按用户格式发出（保证第一条日志格式一致）。
    cfg.flush_pending_warns();
    apply_cfg_side_effects(&cfg);
    log::emit(log::Ev::Boot {
        mlbot_socket: cfg.mlbot_socket.clone(),
        plugins_dir: cfg.plugins_dir.display().to_string(),
    });

    let bus = bus::Bus::new();
    bus.set_command_prefix(cfg.command_prefix.clone());
    bus.set_paths(cfg.base_dir.clone(), cfg.plugins_dir.clone());

    // 安装会话管理器 + 超时清理任务
    let install_mgr = Arc::new(InstallManager::new(
        cfg.plugins_dir.clone(),
        InstallLimits::default(),
    ));
    let reaper = install_mgr.clone().spawn_reaper();

    // 框架生命周期控制通道（ctl 通过 WS 文本帧发来）
    let (ctl_tx, mut ctl_rx) = tokio::sync::mpsc::channel::<CtlAction>(16);

    // 首次绑定监听端点
    let mut listeners = ListenerSet::new(cfg.plugin_sock_dir.clone());
    let pm = plugin::PluginManager::new(
        cfg.mlbot_socket.clone(),
        cfg.exit_signal.clone(),
        cfg.exit_timeout_secs,
        cfg.base_dir.clone(),
    );
    listeners.reconcile(&cfg, &bus, &install_mgr, &pm, &ctl_tx)?;

    // OneBot v11 适配器：type=server 反向 WS（监听，可被多适配器连入）；
    // type=client 正向 WS（主动连出）。uri 必须含应用层协议头，日志打完整 uri。
    // 注：适配器生命周期不纳入 SIGHUP 热重载范围。
    for spec in &cfg.adapter {
        let bus = bus.clone();
        let spec = spec.clone();
        tokio::spawn(async move {
            if let Err(e) = ob11::run_adapter(bus.into(), &spec).await {
                log::emit(log::Ev::AdapterStartFailed {
                    kind: if spec.role == config::AdapterRole::Server {
                        "反向WS".into()
                    } else {
                        "正向WS".into()
                    },
                    uri: spec.uri_full.clone(),
                    reason: e.to_string(),
                });
            }
        });
    }

    pm.start_all(&cfg.base_dir, &cfg.plugins_dir).await?;

    // 主循环：等退出信号 / SIGHUP 热重载 / ctl 生命周期控制帧。
    loop {
        tokio::select! {
            sig = wait_signal() => {
                if matches!(sig, Signal::Shutdown) {
                    log::emit(log::Ev::ShutdownSignal);
                    listeners.close_all();
                    pm.shutdown_all().await;
                    reaper.abort();
                    return Ok(());
                }
                reload_config(&mut listeners, &bus, &install_mgr, &pm, &ctl_tx, "SIGHUP");
            }
            maybe_action = ctl_rx.recv() => {
                let Some(action) = maybe_action else { continue };
                match action {
                    CtlAction::Shutdown => {
                        log::emit(log::Ev::ShutdownSignal);
                        listeners.close_all();
                        pm.shutdown_all().await;
                        reaper.abort();
                        return Ok(());
                    }
                    CtlAction::Reload => {
                        reload_config(&mut listeners, &bus, &install_mgr, &pm, &ctl_tx, "ctl reload");
                    }
                    CtlAction::Restart => {
                        pm.shutdown_all().await;
                        reload_config(&mut listeners, &bus, &install_mgr, &pm, &ctl_tx, "ctl restart");
                        if let Ok(new_cfg) = config::Config::load() {
                            if let Err(e) = pm.start_all(&new_cfg.base_dir, &new_cfg.plugins_dir).await {
                                log::emit(log::Ev::ReloadFailed { reason: e.to_string() });
                            }
                        }
                    }
                }
            }
        }
    }
}

/// 重新加载配置并增量调整监听端点（相同端点不重绑）。
fn reload_config(
    listeners: &mut ListenerSet,
    bus: &bus::Bus,
    install_mgr: &Arc<InstallManager>,
    pm: &plugin::PluginManager,
    ctl_tx: &tokio::sync::mpsc::Sender<CtlAction>,
    reason: &str,
) {
    match config::Config::load() {
        Ok(new_cfg) => {
            // 热重载 log.print / log.lang；reload 之后的日志用新格式。
            log::set_print_format(new_cfg.log_print.as_deref(), Some(&new_cfg.log_lang));
            // 语言可热切换：重新只加载新语言的 mp，旧的 en_US 惰性缓存一并丢弃。
            i18n::init(&new_cfg.base_dir, &new_cfg.plugins_dir, &new_cfg.i18n_lang);
            new_cfg.flush_pending_warns();
            match listeners.reconcile(&new_cfg, bus, install_mgr, pm, ctl_tx) {
                Ok((a_ev, a_http, removed)) => {
                    apply_cfg_side_effects(&new_cfg);
                    bus.set_command_prefix(new_cfg.command_prefix.clone());
                    bus.set_paths(new_cfg.base_dir.clone(), new_cfg.plugins_dir.clone());
                    log::emit(log::Ev::Reload {
                        reason: format!(
                            "{reason}：事件端点 +{a_ev}，HTTP 端点 +{a_http}，移除 {removed}；前缀已更新"
                        ),
                    });
                }
                Err(e) => log::emit(log::Ev::ReloadFailed { reason: e.to_string() }),
            }
        }
        Err(e) => log::emit(log::Ev::ReloadFailed { reason: e.to_string() }),
    }
}

/// 配置加载后的副作用（当前无）。
///
/// 刻意不把 cfg.mlbot_socket 写回进程环境的 MLBOT_SOCKET：
/// Config::load 把 MLBOT_SOCKET 当作最高优先级输入，若这里写回，
/// SIGHUP 重载时就会用旧值压制配置里的 connect.event.uri 变更。
/// 插件所需的 MLBOT_SOCKET 由 plugin.rs 在 spawn 时按 cfg 显式注入；
/// register_ok 的 socket 回显由 serve 的参数传入。
fn apply_cfg_side_effects(_cfg: &config::Config) {}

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

enum Signal {
    Shutdown,
    Reload,
}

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
