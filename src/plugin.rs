//! 插件进程管理：读 plugins.toml + manifest.toml，spawn 子进程，注入 MLBOT_SOCKET；
//! 管理 start/stop/restart/reload 生命周期（命令优先，缺省走信号）。
//! 信号相关逻辑仅 Unix；Windows 用 Child::kill 强杀。

use crate::log;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;

use tokio::process::{Child, Command};
use tokio::sync::Mutex;

use crate::config::{self, Manifest, PluginEntry};

/// start 脚本判定宽限期（毫秒）：脚本在该时间内退出视为「拉起孤儿守护后退出」模式，
/// 超时仍在运行视为「exec/前台守护」模式。
const START_PID_GRACE_MS: u64 = 500;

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
        self.pid.or_else(|| self.child.as_ref().and_then(|c| c.id()))
    }
}

#[derive(Clone)]
pub struct PluginManager {
    inner: Arc<Mutex<ManagerInner>>,
    mlbot_socket: String,
    exit_signal: String,
    exit_timeout_secs: u64,
    shell: String,
}

struct ManagerInner {
    plugins: HashMap<String, RunningPlugin>,
}

impl PluginManager {
    pub fn new(
        mlbot_socket: String,
        exit_signal: String,
        exit_timeout_secs: u64,
        shell: String,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ManagerInner { plugins: HashMap::new() })),
            mlbot_socket,
            exit_signal,
            exit_timeout_secs,
            shell,
        }
    }

    /// 扫描 plugins.toml，校验 manifest（id 必须一致），启动全部插件。
    pub async fn start_all(&self, base_dir: &PathBuf, plugins_dir: &PathBuf) -> anyhow::Result<()> {
        let entries = config::load_plugins(base_dir)?;
        for e in entries {
            if let Err(err) = self.start_one(plugins_dir, &e).await {
                log::emit(log::Ev::PluginStartFailed { id: e.id.clone(), reason: err.to_string() });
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
                manifest.info.id, e.id
            );
        }
        let run = manifest.run.clone().unwrap_or_default();

        let mut rp = RunningPlugin {
            id: e.id.clone(),
            dir: pdir.clone(),
            child: None,
            pid: None,
            start_cmd: run.start.clone(),
            stop_cmd: run.stop.clone(),
            restart_cmd: run.restart.clone(),
            reload_cmd: run.reload.clone(),
        };

        if let Some(start) = run.start.clone() {
            // start 也支持回写 PID：脚本 exec/前台跑守护进程则不回写（我们持有 Child）；
            // 若脚本拉起后台孤儿守护进程，把新 PID 打印到 stdout 末行后自行退出，我们读回。
            let (child, pid) = self.spawn_start(&start, &pdir).await?;
            rp.child = child;
            rp.pid = pid;
        } else {
            // 没有 start：尝试直接 exec 目录内的同名可执行
            let candidate = pdir.join(&e.id);
            if candidate.exists() {
                let mut cmd = Command::new(candidate);
                self.setup_cmd(&mut cmd, &pdir);
                let child = cmd.spawn()?;
                rp.pid = child.id();
                rp.child = Some(child);
            }
        }

        log::emit(log::Ev::PluginStarted { id: e.id.clone(), dir: pdir.display().to_string() });
        self.inner.lock().await.plugins.insert(e.id.clone(), rp);
        Ok(())
    }

    /// 启动 start 脚本，区分两种写法：
    /// 1) 脚本 exec/前台运行守护进程：脚本不退出，我们持有 Child，PID 取 child.id()（无需回写）。
    /// 2) 脚本拉起后台孤儿守护进程、把新 PID 打印到 stdout 首行后退出：我们读回该 PID，
    ///    不持有 Child（守护进程已脱离）。
    /// 判定方式：在 START_PID_GRACE 宽限期内轮询脚本是否退出；退出则按 (2) 读回 stdout，
    /// 超时仍在跑则按 (1) 持有 Child。
    async fn spawn_start(
        &self,
        start: &str,
        pdir: &std::path::Path,
    ) -> anyhow::Result<(Option<Child>, Option<u32>)> {
        let mut cmd = Command::new(&self.shell);
        if cfg!(windows) {
            cmd.arg("/C").arg(start);
        } else {
            cmd.arg("-c").arg(start);
        }
        cmd.current_dir(pdir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .env("MLBOT_SOCKET", &self.mlbot_socket);
        // start 的 shell 自身 PID 就是插件 PID：fork 之后、exec 之前拿到 getpid()，
        // setenv 进 PLUGIN_PID，随后 exec 时该变量随之保留。
        // `exec ./daemon` -> daemon 继承同一 PID，脚本读 $PLUGIN_PID 即自身，无需回写；
        // 孤儿 daemon -> 脚本自行拉后台进程并 echo $! 回写，走下面 stdout 读取分支。
        #[cfg(unix)]
        unsafe {
            cmd.pre_exec(|| {
                let pid = libc::getpid();
                let val = std::ffi::CString::new(pid.to_string())
                    .map_err(|_| std::io::Error::other("PLUGIN_PID 含 NUL"))?;
                libc::setenv(b"PLUGIN_PID\0".as_ptr() as *const _, val.as_ptr(), 1);
                Ok(())
            });
        }
        let mut child = cmd.spawn()?;

        let stdout = child.stdout.take();
        // 后台读 stdout 的任务：读到首个纯数字行即视为回传的 PID 并停止。
        let reader = tokio::spawn(async move {
            use tokio::io::{AsyncBufReadExt, BufReader};
            let mut pid: Option<u32> = None;
            if let Some(so) = stdout {
                let mut br = BufReader::new(so);
                let mut line = String::new();
                loop {
                    line.clear();
                    match br.read_line(&mut line).await {
                        Ok(0) => break,
                        Ok(_) => {
                            // 未回写 PID 前先当作插件正常输出转发，避免吞掉 daemon 的 stdout
                            if line.trim().parse::<u32>().is_ok() {
                                pid = Some(line.trim().parse::<u32>().unwrap());
                                break;
                            }
                            eprint!("{}", line);
                        }
                        Err(_) => break,
                    }
                }
            }
            pid
        });

        // 宽限期内轮询：脚本退出 -> 模式(2)；超时仍在跑 -> 模式(1)
        let deadline = tokio::time::Instant::now()
            + tokio::time::Duration::from_millis(START_PID_GRACE_MS);
        let mut exited = false;
        loop {
            if let Ok(Some(_status)) = child.try_wait() {
                exited = true;
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
        }

        if exited {
            let reported = reader.await.unwrap_or(None);
            if let Some(p) = reported {
                Ok((None, Some(p)))
            } else {
                log::emit(log::Ev::PluginStartNoPid);
                Ok((None, None))
            }
        } else {
            // 仍在运行：exec/前台守护进程，持有 Child
            let pid = child.id();
            Ok((Some(child), pid))
        }
    }

    fn setup_cmd(&self, cmd: &mut Command, pdir: &std::path::Path) {
        cmd.current_dir(pdir)
            .env("MLBOT_SOCKET", &self.mlbot_socket)
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
    }

    pub async fn stop_one(&self, id: &str) -> anyhow::Result<()> {
        let mut guard = self.inner.lock().await;
        if let Some(mut rp) = guard.plugins.remove(id) {
            let pid = rp.effective_pid();
            if let Some(cmd) = rp.stop_cmd.take() {
                let _ = spawn_shell_detached(&cmd, &rp.dir, pid, &self.mlbot_socket, &self.shell);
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
                let _ = spawn_shell_detached(&cmd, &rp.dir, rp.effective_pid(), &self.mlbot_socket, &self.shell);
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
            match run_script_capture(&cmd, &dir, pid, &self.mlbot_socket, &self.shell).await {
                Ok(out) => {
                    if let Some(new_pid) = parse_reported_pid(&out) {
                        let mut guard = self.inner.lock().await;
                        if let Some(rp) = guard.plugins.get_mut(id) {
                            // 新进程由脚本自行拉起，不再由我们持有 Child 句柄
                            rp.child = None;
                            rp.pid = Some(new_pid);
                        }
                        log::emit(log::Ev::PluginRestartDone { id: id.to_string(), pid: new_pid });
                    } else {
                        log::emit(log::Ev::PluginRestartNoPid { id: id.to_string() });
                    }
                }
                Err(err) => log::emit(log::Ev::PluginRestartCmdFailed { id: id.to_string(), reason: err.to_string() }),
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

fn spawn_shell_detached(
    cmd: &str,
    pdir: &std::path::Path,
    plugin_pid: Option<u32>,
    mlbot_socket: &str,
    shell: &str,
) -> anyhow::Result<()> {
    let mut c = Command::new(shell);
    if cfg!(windows) {
        c.arg("/C").arg(cmd);
    } else {
        c.arg("-c").arg(cmd);
    }
    c.current_dir(pdir)
        .stdin(Stdio::null())
        .env("MLBOT_SOCKET", mlbot_socket);
    if let Some(p) = plugin_pid {
        c.env("PLUGIN_PID", p.to_string());
    }
    c.spawn()?;
    Ok(())
}

/// 运行脚本并捕获 stdout（用于自定义 restart 读回新 PID）。
/// 注入 PLUGIN_PID（旧 PID）与 MLBOT_SOCKET，cwd 设为插件目录。
#[allow(dead_code)] // 预留：自定义 restart 脚本捕获
async fn run_script_capture(
    cmd: &str,
    pdir: &std::path::Path,
    plugin_pid: Option<u32>,
    mlbot_socket: &str,
    shell: &str,
) -> anyhow::Result<String> {
    let mut c = Command::new(shell);
    if cfg!(windows) {
        c.arg("/C").arg(cmd);
    } else {
        c.arg("-c").arg(cmd);
    }
    c.current_dir(pdir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .env("MLBOT_SOCKET", mlbot_socket);
    if let Some(p) = plugin_pid {
        c.env("PLUGIN_PID", p.to_string());
    }
    let mut child = c.spawn()?;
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
