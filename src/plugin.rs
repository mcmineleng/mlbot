//! 插件进程管理：读 plugins.toml + manifest.toml，spawn 子进程，注入 MLBOT_SOCKET；
//! 管理 start/stop/restart/reload 生命周期（命令优先，缺省走信号）。
//! 信号相关逻辑仅 Unix；Windows 用 Child::kill 强杀。

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;

use tokio::process::{Child, Command};
use tokio::sync::Mutex;

use crate::config::{self, Manifest, PluginEntry};

#[derive(Debug)]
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
                tracing::error!("插件 {} 启动失败: {}", e.id, err);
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
            let child = self.spawn_shell(&start, &pdir)?;
            rp.pid = child.id();
            rp.child = Some(child);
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

        tracing::info!("插件已启动: {} (dir={})", e.id, pdir.display());
        self.inner.lock().await.plugins.insert(e.id.clone(), rp);
        Ok(())
    }

    fn spawn_shell(&self, start: &str, pdir: &std::path::Path) -> anyhow::Result<Child> {
        let mut cmd = Command::new(&self.shell);
        if cfg!(windows) {
            cmd.arg("/C").arg(start);
        } else {
            cmd.arg("-c").arg(start);
        }
        self.setup_cmd(&mut cmd, pdir);
        Ok(cmd.spawn()?)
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
                        tracing::info!("插件 {} 重启完成，新 PID={}", id, new_pid);
                    } else {
                        tracing::warn!(
                            "插件 {} 的 restart 命令未回传有效 PID，后续 stop/reload 可能无法定位进程",
                            id
                        );
                    }
                }
                Err(err) => tracing::error!("插件 {} restart 命令执行失败: {}", id, err),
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
fn send_hup(pid: u32) {
    #[cfg(unix)]
    unsafe {
        libc::kill(pid as i32, libc::SIGHUP);
    }
    #[cfg(not(unix))]
    let _ = pid;
}
