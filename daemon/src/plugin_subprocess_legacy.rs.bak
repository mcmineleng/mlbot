//! 插件进程管理：读 plugins.toml + manifest.toml，spawn 子进程，注入 MLBOT_SOCKET；
//! 管理 start/stop/restart/reload 生命周期（命令优先，缺省走信号）。
//! 所有命令均直接执行（不起 shell）；stop/restart/reload 额外注入 PLUGIN_PID 作为插件 PID。
//! 信号相关逻辑仅 Unix；Windows 用 Child::kill 强杀。

use crate::log;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;

use tokio::process::{Child, Command};
use tokio::sync::Mutex;

use crate::config::{self, Manifest, PluginEntry};

#[derive(Debug)]
#[allow(dead_code)] // 部分字段为插件 reload/restart 预留，暂未全量接线
pub struct RunningPlugin {
    pub id: String,
    pub dir: PathBuf,
    pub child: Option<Child>,
    /// 当前插件进程的有效 PID：mlbot 自己 spawn 的取 child.id()；
    /// 若是自定义 restart 脚本自行拉起、并把新 PID 写回，则记在这里。
    pub pid: Option<u32>,
    pub start_cmd: Option<String>,
    pub stop_cmd: Option<String>,
    pub restart_cmd: Option<String>,
    pub reload_cmd: Option<String>,
}

impl RunningPlugin {
    /// 生效 PID：优先外部写回的 pid，其次子进程的 pid。
    fn effective_pid(&self) -> Option<u32> {
        self.pid
            .or_else(|| self.child.as_ref().and_then(|c| c.id()))
    }
}

#[derive(Clone)]
pub struct PluginManager {
    inner: Arc<Mutex<ManagerInner>>,
    mlbot_socket: String,
    exit_signal: String,
    exit_timeout_secs: u64,
    /// 配置目录：插件数据/缓存目录都挂在它下面
    base_dir: PathBuf,
}

struct ManagerInner {
    plugins: HashMap<String, RunningPlugin>,
}

impl PluginManager {
    pub fn new(
        mlbot_socket: String,
        exit_signal: String,
        exit_timeout_secs: u64,
        base_dir: PathBuf,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ManagerInner {
                plugins: HashMap::new(),
            })),
            mlbot_socket,
            exit_signal,
            exit_timeout_secs,
            base_dir,
        }
    }

    /// 扫描 plugins.toml，校验 manifest（id 必须一致），启动全部插件。
    pub async fn start_all(&self, base_dir: &PathBuf, plugins_dir: &PathBuf) -> anyhow::Result<()> {
        let entries = config::load_plugins(base_dir)?;
        for e in entries {
            if !e.is_enabled() {
                continue;
            }
            if let Err(err) = self.start_one(plugins_dir, &e).await {
                log::emit(log::Ev::PluginStartFailed {
                    id: e.id.clone(),
                    reason: err.to_string(),
                });
            }
        }
        Ok(())
    }

    async fn start_one(&self, plugins_dir: &PathBuf, e: &PluginEntry) -> anyhow::Result<()> {
        let pdir = plugins_dir.join(e.dir_name());
        let manifest = Manifest::load(&pdir)?;
        if manifest.info.id != e.id {
            anyhow::bail!(
                "manifest id({}) 与 plugins.toml id({}) 不一致，拒载",
                manifest.info.id,
                e.id
            );
        }
        let run = manifest.run.clone().unwrap_or_default();

        // start/stop/... 按当前平台解析（写 sh/cmd 分流，或旧写法 command.start）
        let start_cmd = run.start();
        let stop_cmd = run.stop();
        let restart_cmd = run.restart();
        let reload_cmd = run.reload();

        let mut rp = RunningPlugin {
            id: e.id.clone(),
            dir: pdir.clone(),
            child: None,
            pid: None,
            start_cmd: start_cmd.clone(),
            stop_cmd: stop_cmd.clone(),
            restart_cmd: restart_cmd.clone(),
            reload_cmd: reload_cmd.clone(),
        };

        if let Some(start) = start_cmd {
            // start 直接执行（不起 shell）：spawn 出的就是插件进程本体，PID 取 child.id()。
            // 不读 stdout 回写，也不注入 PLUGIN_PID（启动阶段注入无意义）。
            let mut child = self.spawn_start(&start, &pdir, &e.id)?;
            pump_stderr(&mut child, &e.id, "plugins_stderr");
            rp.pid = child.id();
            rp.child = Some(child);
        } else {
            // 没有 start：尝试直接 exec 目录内的同名可执行
            let candidate = pdir.join(&e.id);
            if candidate.exists() {
                let mut cmd = Command::new(candidate);
                self.setup_cmd(&mut cmd, &pdir, &e.id);
                let mut child = cmd.spawn()?;
                pump_stderr(&mut child, &e.id, "plugins_stderr");
                rp.pid = child.id();
                rp.child = Some(child);
            }
        }

        log::emit(log::Ev::PluginStarted {
            id: e.id.clone(),
            dir: pdir.display().to_string(),
        });
        self.inner.lock().await.plugins.insert(e.id.clone(), rp);
        Ok(())
    }

    /// 直接执行 start 命令（不起 shell）：spawn 出的就是插件进程本体，PID 取 child.id()。
    /// 不读 stdout 回写，也不注入 PLUGIN_PID（启动阶段注入无意义）。
    fn spawn_start(&self, start: &str, pdir: &std::path::Path, plugin_id: &str) -> anyhow::Result<Child> {
        let (program, args) = command_tokens(start);
        anyhow::ensure!(!program.is_empty(), "start 命令为空");
        let mut cmd = Command::new(resolve_program(&program, pdir));
        cmd.args(args);
        self.setup_cmd(&mut cmd, pdir, plugin_id);
        Ok(cmd.spawn()?)
    }

    fn setup_cmd(&self, cmd: &mut Command, pdir: &std::path::Path, plugin_id: &str) {
        cmd.current_dir(pdir)
            .env("MLBOT_SOCKET", &self.mlbot_socket)
            .stdin(Stdio::null())
            // stdout 丢弃（避免污染框架的 --json 输出流）；stderr 交给框架捕获，
            // 由 pump_stderr 逐行转成 log 帧，而不是靠进程继承直接透传。
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        inject_plugin_env(cmd, &self.base_dir, plugin_id);
    }

    /// 对端 PID 是否为框架自己 spawn 的插件进程（含脚本写回的新 PID）。
    /// 供万能 socket 按 SO_PEERCRED 做连接身份分级：命中 => 插件进程，否则外部连接。
    pub fn is_owned_pid(&self, pid: u32) -> bool {
        // 此处的同步快查用一个 try_lock：拿不到锁时视为非插件进程（保守），
        // 避免阻塞 serve 的 accept 循环；正常启动期锁空闲，命中判定准确。
        match self.inner.try_lock() {
            Ok(guard) => guard
                .plugins
                .values()
                .any(|rp| rp.effective_pid() == Some(pid)),
            Err(_) => false,
        }
    }

    /// 按 id 临时启动一个插件（不要求已在 plugins.toml 启用）。
    /// 目录名默认取 id；若 plugins.toml 中配置了不同 dir，由调用方保证目录存在。
    pub async fn start_by_id(&self, plugins_dir: &PathBuf, id: &str) -> anyhow::Result<()> {
        let entry = PluginEntry {
            id: id.to_string(),
            dir: None,
            enabled: Some(true),
        };
        self.start_one(plugins_dir, &entry).await
    }

    pub async fn stop_one(&self, id: &str) -> anyhow::Result<()> {
        let mut guard = self.inner.lock().await;
        if let Some(mut rp) = guard.plugins.remove(id) {
            let pid = rp.effective_pid();
            if let Some(cmd) = rp.stop_cmd.take() {
                let _ = spawn_detached(
                    &cmd, &rp.dir, pid, &self.mlbot_socket, &self.base_dir, id, "stop_stderr",
                );
            }
            if let Some(mut child) = rp.child.take() {
                drop(guard);
                signal_child(&mut child, &self.exit_signal);
                let _ = wait_timeout(child, self.exit_timeout_secs).await;
            }
        }
        Ok(())
    }

    #[allow(dead_code)] // 预留：插件热重载 API
    pub async fn reload_one(&self, id: &str) -> anyhow::Result<()> {
        let guard = self.inner.lock().await;
        if let Some(rp) = guard.plugins.get(id) {
            if let Some(cmd) = rp.reload_cmd.clone() {
                let _ = spawn_detached(
                    &cmd, &rp.dir, rp.effective_pid(), &self.mlbot_socket, &self.base_dir, id,
                    "reload_stderr",
                );
            } else {
                if let Some(pid) = rp.effective_pid() {
                    send_hup(pid);
                }
            }
        }
        Ok(())
    }

    #[allow(dead_code)] // 预留：插件重启 API
    pub async fn restart_one(&self, id: &str) -> anyhow::Result<()> {
        let (has_custom, pid, dir) = {
            let guard = self.inner.lock().await;
            match guard.plugins.get(id) {
                Some(p) => (p.restart_cmd.clone(), p.effective_pid(), p.dir.clone()),
                None => return Ok(()),
            }
        };
        if let Some(cmd) = has_custom {
            // 自定义 restart：脚本负责停旧起新，并把新 PID 写到 stdout 最后一行回传。
            // 同时注入 PLUGIN_PID（旧 PID）与 MLBOT_SOCKET 供脚本使用。
            match run_script_capture(&cmd, &dir, pid, &self.mlbot_socket, &self.base_dir, id, "restart_stderr").await {
                Ok(out) => {
                    if let Some(new_pid) = parse_reported_pid(&out) {
                        let mut guard = self.inner.lock().await;
                        if let Some(rp) = guard.plugins.get_mut(id) {
                            // 新进程由脚本自行拉起，不再由我们持有 Child 句柄
                            rp.child = None;
                            rp.pid = Some(new_pid);
                        }
                        log::emit(log::Ev::PluginRestartDone {
                            id: id.to_string(),
                            pid: new_pid,
                        });
                    } else {
                        log::emit(log::Ev::PluginRestartNoPid { id: id.to_string() });
                    }
                }
                Err(err) => log::emit(log::Ev::PluginRestartCmdFailed {
                    id: id.to_string(),
                    reason: err.to_string(),
                }),
            }
        } else {
            // 缺省：先停再交由上层重建
            self.stop_one(id).await.ok();
        }
        Ok(())
    }

    pub async fn shutdown_all(&self) {
        let ids: Vec<String> = {
            let guard = self.inner.lock().await;
            guard.plugins.keys().cloned().collect()
        };
        for id in ids {
            self.stop_one(&id).await.ok();
        }
    }
}

/// 把子进程的 stderr 逐行转成框架 log 帧，走统一日志通道（渲染 + JSON + 历史查询）。
/// source 用插件 ID、target 用传入的 `*_stderr` 类别、msg 为该行原文。
/// 子进程必须已设 `Stdio::piped()`；take 走 stderr 后原 `Child` 仍可 id()/wait()。
fn pump_stderr(child: &mut Child, plugin_id: &str, target: &'static str) {
    let Some(stderr) = child.stderr.take() else {
        return;
    };
    let source = plugin_id.to_string();
    tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            log::emit_plugin(
                log::LogEntry {
                    time: String::new(),      // 由 emit_plugin 用当前时刻强制覆盖
                    time_zone: String::new(), // 由 emit_plugin 用本地时区强制覆盖
                    level: log::Level::Info,
                    source: String::new(),    // 由 emit_plugin 用 plugin_id 强制覆盖
                    target: target.to_string(),
                    target_msg: None,
                    msg: Some(line),
                    data: Default::default(),
                },
                &source,
            );
        }
    });
}

/// 把命令字符串按空白拆成 (程序, 参数)。直接执行不起 shell，不做引号/变量展开。
fn command_tokens(cmd: &str) -> (String, Vec<String>) {
    let mut it = cmd.split_whitespace();
    let program = it.next().unwrap_or("").to_string();
    let args = it.map(|s| s.to_string()).collect();
    (program, args)
}

/// 直接执行时解析程序路径：含路径分隔符的按原样（相对路径基于 cwd）；
/// 否则若插件目录内存在同名文件则用它，交给 PATH 查找可执行文件。
fn resolve_program(program: &str, pdir: &std::path::Path) -> String {
    if program.contains('/') || program.contains('\\') {
        return program.to_string();
    }
    let local = pdir.join(program);
    if local.exists() {
        return local.to_string_lossy().into_owned();
    }
    program.to_string()
}

/// 注入插件数据目录环境变量（start / stop / restart / reload 各路径一致）：
///   MLBOT_PLUGIN_DATA  = <配置目录>/data/plugins/<id>
///   MLBOT_PLUGIN_CACHE = <配置目录>/cache/<id>
/// 顺手把目录建出来，插件拿来即可写文件。
fn inject_plugin_env(cmd: &mut Command, base_dir: &std::path::Path, plugin_id: &str) {
    let _ = crate::storage::ensure_plugin_dirs(base_dir, plugin_id);
    cmd.env(
        "MLBOT_PLUGIN_DATA",
        crate::storage::data_dir(base_dir, plugin_id),
    )
    .env(
        "MLBOT_PLUGIN_CACHE",
        crate::storage::cache_dir(base_dir, plugin_id),
    );
}

/// 直接执行控制命令（不起 shell），注入 PLUGIN_PID（插件 PID）与 MLBOT_SOCKET。
/// stderr 由框架捕获转成 log 帧（source=plugin_id, target=stderr_target）。
fn spawn_detached(
    cmd: &str,
    pdir: &std::path::Path,
    plugin_pid: Option<u32>,
    mlbot_socket: &str,
    base_dir: &std::path::Path,
    plugin_id: &str,
    stderr_target: &'static str,
) -> anyhow::Result<()> {
    let (program, args) = command_tokens(cmd);
    anyhow::ensure!(!program.is_empty(), "命令为空");
    let mut c = Command::new(resolve_program(&program, pdir));
    c.args(args)
        .current_dir(pdir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .env("MLBOT_SOCKET", mlbot_socket);
    inject_plugin_env(&mut c, base_dir, plugin_id);
    if let Some(p) = plugin_pid {
        c.env("PLUGIN_PID", p.to_string());
    }
    let mut child = c.spawn()?;
    pump_stderr(&mut child, plugin_id, stderr_target);
    Ok(())
}

/// 直接执行命令并捕获 stdout（用于自定义 restart 读回新 PID）。
/// 注入 PLUGIN_PID（插件旧 PID）与 MLBOT_SOCKET，cwd 设为插件目录。
#[allow(dead_code)] // 预留：自定义 restart 脚本捕获
async fn run_script_capture(
    cmd: &str,
    pdir: &std::path::Path,
    plugin_pid: Option<u32>,
    mlbot_socket: &str,
    base_dir: &std::path::Path,
    plugin_id: &str,
    stderr_target: &'static str,
) -> anyhow::Result<String> {
    let (program, args) = command_tokens(cmd);
    anyhow::ensure!(!program.is_empty(), "命令为空");
    let mut c = Command::new(resolve_program(&program, pdir));
    c.args(args)
        .current_dir(pdir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("MLBOT_SOCKET", mlbot_socket);
    inject_plugin_env(&mut c, base_dir, plugin_id);
    if let Some(p) = plugin_pid {
        c.env("PLUGIN_PID", p.to_string());
    }
    let mut child = c.spawn()?;
    pump_stderr(&mut child, plugin_id, stderr_target);
    let out = if let Some(mut so) = child.stdout.take() {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        let _ = so.read_to_end(&mut buf).await;
        String::from_utf8_lossy(&buf).into_owned()
    } else {
        String::new()
    };
    let _ = child.wait().await;
    Ok(out)
}

/// 从脚本输出里解析回传的 PID：取最后一个非空行，需为纯数字。
#[allow(dead_code)] // 预留：自定义 restart 回传 PID 解析
fn parse_reported_pid(out: &str) -> Option<u32> {
    let mut last: Option<u32> = None;
    for line in out.lines() {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        if let Ok(p) = t.parse::<u32>() {
            last = Some(p);
        }
    }
    last
}

async fn wait_timeout(mut child: Child, secs: u64) -> anyhow::Result<()> {
    let dur = tokio::time::Duration::from_secs(secs);
    tokio::select! {
        _ = child.wait() => {},
        _ = tokio::time::sleep(dur) => {
            let _ = child.kill().await;
        }
    }
    Ok(())
}

/// 依策略发信号。Unix 用 kill(pid, sig)；Windows 仅支持 kill（强杀）。
fn signal_child(child: &mut Child, policy: &str) {
    #[cfg(unix)]
    {
        if let Some(pid) = child.id() {
            let sig = match policy.to_uppercase().as_str() {
                "SIGINT" => libc::SIGINT,
                "SIGKILL" => libc::SIGKILL,
                _ => libc::SIGTERM,
            };
            unsafe { libc::kill(pid as i32, sig) };
        }
    }
    #[cfg(not(unix))]
    {
        // Windows 无 POSIX 信号，直接强杀；policy 仅记录语义
        let _ = policy;
        let _ = child.start_kill();
    }
}

/// 发 SIGHUP（reload 缺省）。仅 Unix。
#[allow(dead_code)] // 预留：reload 缺省信号
fn send_hup(pid: u32) {
    #[cfg(unix)]
    unsafe {
        libc::kill(pid as i32, libc::SIGHUP);
    }
    #[cfg(not(unix))]
    let _ = pid;
}
