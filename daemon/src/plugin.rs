//! 插件管理（纯 Wasm 运行器）：一插件一 Store + 独立线程跑 plugin_main；
//! stop/reload 经 mpsc 控制通道在插件安全点（ctl_poll）生效，死循环由 epoch 中断兜底；
//! drop Store = 真卸载。子进程插件模型已废弃。

use crate::log;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;

use crate::config::{self, Manifest};
use crate::wasm::engine::{self, ModuleCache, WasmPlugin};
use crate::wasm::host::{self, PluginMailbox};
use crate::wasm::registry::{self, ctl_channel, CtlMsg, CtlTx};
use crate::wasm::router::Router;
use crate::wasm::services::RealServices;
use crate::wasm::host::SharedServices;
use crate::wasm::uds_tunnels::UdsTunnels;
use crate::wasm::store_query;

#[derive(Debug)]
pub struct RunningWasm {
    pub name: String,
    pub stop_flag: Arc<std::sync::atomic::AtomicBool>,
    pub epoch: Arc<std::sync::atomic::AtomicU64>,
    pub handle: Option<std::thread::JoinHandle<i32>>,
    ctl_tx: CtlTx,
}

#[derive(Clone)]
pub struct PluginManager {
    inner: Arc<Mutex<ManagerInner>>,
    modules: ModuleCache,
    services: SharedServices,
    router: Router,
    uds: UdsTunnels,
    base_dir: PathBuf,
    exit_timeout_secs: u64,
}

struct ManagerInner {
    plugins: HashMap<String, RunningWasm>,
}

impl PluginManager {
    pub fn new(
        _mlbot_socket: String,
        _exit_signal: String,
        exit_timeout_secs: u64,
        base_dir: PathBuf,
    ) -> Self {
        Self::with_services(
            base_dir.clone(),
            Arc::new(RealServices::new(base_dir.clone())) as SharedServices,
            exit_timeout_secs,
        )
    }

    /// 测试/注入用：自定义 HostServices 实现。
    pub fn with_services(
        base_dir: PathBuf,
        services: SharedServices,
        exit_timeout_secs: u64,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ManagerInner {
                plugins: HashMap::new(),
            })),
            modules: ModuleCache::new(),
            services,
            router: Router::new(),
            uds: UdsTunnels::new(),
            base_dir,
            exit_timeout_secs,
        }
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    pub fn uds(&self) -> &UdsTunnels {
        &self.uds
    }

    /// 扫描 plugins.toml，启动全部启用插件。
    pub async fn start_all(&self, base_dir: &Path, plugins_dir: &Path) -> anyhow::Result<()> {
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

    /// 启动单插件：编译/取缓存 Module → 建 Store+Instance → 开线程跑 plugin_main。
    pub async fn start_one(
        &self,
        plugins_dir: &Path,
        entry: &config::PluginEntry,
    ) -> anyhow::Result<()> {
        let dir_name = entry.dir_name().to_string();
        let plugin_dir = plugins_dir.join(&dir_name);
        let wasm_path = engine::resolve_wasm_path(&plugin_dir);
        if !wasm_path.exists() {
            anyhow::bail!("插件 {} 未找到 wasm 产物: {}", entry.id, wasm_path.display());
        }

        let manifest = Manifest::load(&plugin_dir).ok();
        let name = entry.id.clone();
        let module = self.modules.get_or_compile(&name, &wasm_path)?;

        let mailbox = PluginMailbox::new();
        registry::register_mailbox(&entry.id, mailbox.clone());
        let (ctl_tx, ctl_rx) = ctl_channel();

        let wasi_ctx = host::build_wasi_ctx(&plugin_dir, &name)?;
        let shared_ctl_rx = host::SharedCtlRx(std::sync::Arc::new(std::sync::Mutex::new(ctl_rx)));
        let mut plugin = WasmPlugin::instantiate_with_services(
            &module,
            &name,
            wasi_ctx,
            self.services.clone(),
            self.router.clone(),
            self.uds.clone(),
            mailbox,
            shared_ctl_rx,
        )?;
        // 线程启动前先设好插件自己的 i18n domain（见 engine.rs 注释约定）
        plugin.host_state_mut().plugin_domain = name.clone();

        let stop_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let epoch = Arc::new(std::sync::atomic::AtomicU64::new(engine::GLOBAL_EPOCH.load(
            std::sync::atomic::Ordering::SeqCst,
        )));
        let flag = stop_flag.clone();
        let pname = name.clone();

        let handle = std::thread::Builder::new()
            .name(format!("wasm-{name}"))
            .spawn(move || {
                let code = match plugin.call_main("") {
                    Ok(c) => c,
                    Err(e) => {
                        log::emit(log::Ev::PluginStartFailed {
                            id: pname.clone(),
                            reason: format!("stop: plugin_main 退出異常: {e}"),
                        });
                        -1
                    }
                };
                // main 返回后尝试调 plugin_stop（优雅收尾），随后 drop(plugin) 真卸载
                if let Err(e) = plugin.call_stop() {
                    log::emit(log::Ev::PluginStartFailed {
                        id: pname.clone(),
                        reason: format!("plugin_stop 调用失败: {e}"),
                    });
                }
                drop(plugin);
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                code
            })?;

        let mut inner = self.inner.lock().await;
        inner.plugins.insert(
            name,
            RunningWasm {
                name: entry.id.clone(),
                stop_flag,
                epoch,
                handle: Some(handle),
                ctl_tx,
            },
        );
        Ok(())
    }

    pub async fn start_by_id(&self, id: &str) -> anyhow::Result<()> {
        let entries = config::load_plugins(&self.base_dir)?;
        let plugins_dir = self.base_dir.join("plugins");
        if let Some(e) = entries.into_iter().find(|e| e.id == id) {
            self.start_one(&plugins_dir, &e).await
        } else {
            anyhow::bail!("插件 {id} 不在 plugins.toml 中")
        }
    }

    /// 停止：先发 CtlMsg::Stop，再递增 epoch 打断阻塞中的插件；超时未退则再 bump epoch。
    pub async fn stop_one(&self, id: &str) -> anyhow::Result<()> {
        let running = {
            let mut inner = self.inner.lock().await;
            inner.plugins.remove(id)
        };
        let Some(mut r) = running else { return Ok(()) };
        let _ = r.ctl_tx.send(CtlMsg::Stop);
        r.stop_flag
            .store(true, std::sync::atomic::Ordering::SeqCst);
        engine::bump_epoch();
        let handle = r.handle.take();
        let timeout = Duration::from_secs(self.exit_timeout_secs.max(1));
        let joined = tokio::task::spawn_blocking(move || {
            let Some(h) = handle else { return true };
            h.join_timeout(timeout).is_some()
        })
        .await
        .unwrap_or(false);
        if !joined {
            // 仍未退：再 bump 一次 epoch（下一次 wasm 触碰即 trap），记日志不强行 abort
            engine::bump_epoch();
            log::emit(log::Ev::PluginStartFailed {
                id: id.to_string(),
                reason: format!("插件 {id} 未能在 {timeout:?} 内退出，已再次发送 epoch 中断"),
            });
        }
        registry::unregister_mailbox(id);
        self.router.unregister_plugin(id);
        Ok(())
    }

    /// 重载：发 CtlMsg::Reload（插件 ctl_poll 感知；未导出 plugin_reload 时只通知）。
    pub async fn reload_one(&self, id: &str) -> anyhow::Result<()> {
        let inner = self.inner.lock().await;
        if let Some(r) = inner.plugins.get(id) {
            let _ = r.ctl_tx.send(CtlMsg::Reload);
            engine::bump_epoch();
            Ok(())
        } else {
            anyhow::bail!("插件 {id} 未运行")
        }
    }

    pub async fn restart_one(&self, id: &str) -> anyhow::Result<()> {
        let plugins_dir = self.base_dir.join("plugins");
        let entry = {
            let entries = config::load_plugins(&self.base_dir)?;
            entries.into_iter().find(|e| e.id == id)
        };
        self.stop_one(id).await?;
        if let Some(e) = entry {
            self.start_one(&plugins_dir, &e).await?;
        }
        Ok(())
    }

    pub async fn shutdown_all(&self) {
        let ids: Vec<String> = {
            let inner = self.inner.lock().await;
            inner.plugins.keys().cloned().collect()
        };
        for id in ids {
            let _ = self.stop_one(&id).await;
        }
    }

    /// 事件投递：推入插件 mailbox，插件在 main 循环里 poll_event 取。
    pub fn dispatch_event(&self, plugin_id: &str, json: &str) -> bool {
        registry::mailbox_of(plugin_id)
            .map(|mb| mb.push_event(json.to_string()))
            .is_some()
    }

    /// 记录框架日志到环形缓冲（供插件 query_log scope=framework 查询）
    pub fn push_framework_log(&self, entry: serde_json::Value) {
        store_query::push_framework_log(&self.base_dir, entry);
    }

    pub async fn list_running(&self) -> Vec<String> {
        let inner = self.inner.lock().await;
        inner.plugins.keys().cloned().collect()
    }

    /// 旧插件子进程 PID 归属判断：纯 Wasm 模型下恒 false。
    pub fn is_owned_pid(&self, _pid: u32) -> bool {
        false
    }
}

/// 框架日志环形缓冲访问（供 store_query 查询用）。
pub fn recent_logs_ref() -> &'static std::sync::Mutex<VecDeque<serde_json::Value>> {
    store_query::recent_logs()
}

/// JoinHandle 超时等待：std 的 JoinHandle 无超时 join，轮询 is_finished + 短睡兜底。
/// 完成返回 Some(结果)，超时返回 None。
trait JoinTimeout<T> {
    fn join_timeout(self, timeout: Duration) -> Option<std::thread::Result<T>>;
}

impl<T> JoinTimeout<T> for std::thread::JoinHandle<T> {
    fn join_timeout(self, timeout: Duration) -> Option<std::thread::Result<T>> {
        let deadline = std::time::Instant::now() + timeout;
        let mut h = Some(self);
        loop {
            let handle = h.as_ref().unwrap();
            if handle.is_finished() {
                return Some(h.take().unwrap().join());
            }
            if std::time::Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}
