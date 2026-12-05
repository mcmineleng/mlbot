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
    pub start_cmd: Option<String>,
    pub stop_cmd: Option<String>,
    pub restart_cmd: Option<String>,
    pub reload_cmd: Option<String>,
}

#[derive(Clone)]
pub struct PluginManager {
    inner: Arc<Mutex<ManagerInner>>,
    mlbot_socket: String,
    exit_signal: String,
    exit_timeout_secs: u64,
}

struct ManagerInner {
    plugins: HashMap<String, RunningPlugin>,
}

impl PluginManager {
    pub fn new(mlbot_socket: String, exit_signal: String, exit_timeout_secs: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ManagerInner { plugins: HashMap::new() })),
            mlbot_socket,
            exit_signal,
            exit_timeout_secs,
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
            start_cmd: run.start.clone(),
            stop_cmd: run.stop.clone(),
            restart_cmd: run.restart.clone(),
            reload_cmd: run.reload.clone(),
        };

        if let Some(start) = run.start.clone() {
            rp.child = Some(self.spawn_shell(&start, &pdir)?);
        } else {
            // 没有 start：尝试直接 exec 目录内的同名可执行
            let candidate = pdir.join(&e.id);
            if candidate.exists() {
                let mut cmd = Command::new(candidate);
                self.setup_cmd(&mut cmd, &pdir);
                rp.child = Some(cmd.spawn()?);
            }
        }

        tracing::info!("插件已启动: {} (dir={})", e.id, pdir.display());
        self.inner.lock().await.plugins.insert(e.id.clone(), rp);
        Ok(())
    }

    fn spawn_shell(&self, start: &str, pdir: &std::path::Path) -> anyhow::Result<Child> {
        let mut cmd = Command::new(shell());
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
            if let Some(cmd) = rp.stop_cmd.take() {
                let _ = spawn_shell_detached(&cmd, &rp.dir);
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
                let _ = spawn_shell_detached(&cmd, &rp.dir);
            } else {
                if let Some(child) = rp.child.as_ref() {
                    if let Some(pid) = child.id() {
                        send_hup(pid);
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn restart_one(&self, id: &str) -> anyhow::Result<()> {
        let has_custom = {
            let guard = self.inner.lock().await;
            guard.plugins.get(id).and_then(|p| p.restart_cmd.clone())
        };
        if let Some(cmd) = has_custom {
            let dir = {
                let guard = self.inner.lock().await;
                guard.plugins.get(id).map(|p| p.dir.clone()).unwrap_or_default()
            };
            let _ = spawn_shell_detached(&cmd, &dir);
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

fn shell() -> &'static str {
    if cfg!(windows) { "cmd" } else { "sh" }
}

fn spawn_shell_detached(cmd: &str, pdir: &std::path::Path) -> anyhow::Result<()> {
    let mut c = Command::new(shell());
    if cfg!(windows) {
        c.arg("/C").arg(cmd);
    } else {
        c.arg("-c").arg(cmd);
    }
    c.current_dir(pdir).stdin(Stdio::null());
    c.spawn()?;
    Ok(())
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
