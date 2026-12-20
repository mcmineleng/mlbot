//! 插件管理（纯 Wasm 运行器）：一插件一 Store + 独立线程跑 plugin_main；
//! stop/reload 经 mpsc 控制通道在插件安全点（ctl_poll）生效，死循环由 epoch 中断兜底；
//! drop Store = 真卸载。子进程插件模型已废弃。

use crate::log;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;

use crate::config::{self, Manifest};
use crate::wasm::engine::{self, ModuleCache, WasmPlugin};
use crate::wasm::host::HostState;
use crate::wasm::registry::{
    self, ctl_channel, CtlMsg, CtlTx, PluginMailbox,
};
use crate::wasm::router::Router;
use crate::wasm::services::{self, RealServices, SharedServices};
use crate::wasm::uds_tunnels::UdsTunnels;

/// 历史事件存储上限（内存侧；落盘由 storage 层负责）
const LOG_MEM_LIMIT: usize = 2000;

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
    /// 框架日志环形缓冲（供插件 query_log 查 framework 域）
    log_ring: Arc<Mutex<Vec<serde_json::Value>>>,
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
            log_ring: Arc::new(Mutex::new(VecDeque::with_capacity(LOG_MEM_LIMIT))),
        }
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    pub fn uds(&self) -> &UdsTunnels {
        &self.uds
    }

    /// 扫描 plugins.toml，启动全部启用插件。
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

    /// 启动单插件：编译/取缓存 Module → 建 Store+Instance → 开线程跑 plugin_main。
    pub async fn start_one(
        &self,
        plugins_dir: &PathBuf,
        entry: &config::PluginEntry,
    ) -> anyhow::Result<()> {
        let dir_name = entry.dir_name().to_string();
        let plugin_dir = plugins_dir.join(&dir_name);
        let wasm_path = engine::resolve_wasm_path(&plugin_dir);
        if !wasm_path.exists() {
            anyhow::bail!("插件 {} 未找到 wasm 产物: {}", entry.id, wasm_path.display());
        }

        let manifest = Manifest::load(&plugin_dir).ok();
        let module = self.modules.get_or_compile(&wasm_path)?;

        let mailbox = PluginMailbox::new();
        registry::register_mailbox(&entry.id, mailbox.clone());
        let (ctl_tx, ctl_rx) = ctl_channel();

        let mut wasi_ctx = engine::build_wasi_ctx(&plugin_dir, manifest.as_ref())?;
        let services: SharedServices = self.services.clone();
        let router = self.router.clone();
        let uds = self.uds.clone();
        let name = entry.id.clone();
        let mut plugin = WasmPlugin::instantiate_with_services(
            &module,
            &name,
            wasi_ctx,
            self.services.clone(),
            self.router.clone(),
            self.uds.clone(),
            mailbox,
            ctl_rx,
            services,
            router,
            uds,
            mailbox,
            ctl_rx,
        )?;
        // 线程启动前先设好插件自己的 i18n domain（见 engine.rs 注释约定）
        plugin.host_state_mut().plugin_domain = name.clone();

        let stop_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let epoch = Arc::new(std::sync::atomic::AtomicU64::new(engine::GLOBAL_EPOCH.load(
            std::sync::atomic::Ordering::SeqCst,
        )));
        let flag = stop_flag.clone();
        let ep = epoch.clone();
        let pname = name.clone();

        let handle = std::thread::Builder::new()
            .name(format!("wasm-{name}"))
            .spawn(move || {
                let code = match plugin.call_main("") {
                    Ok(c) => c,
                    Err(e) => {
                        log::emit(log::Ev::PluginError {
                            id: pname.clone(),
                            reason: format!("plugin_main 退出异常: {e}"),
                        });
                        -1
                    }
                };
                // main 返回后尝试调 plugin_stop（优雅收尾），随后 drop(plugin) 真卸载
                if let Err(e) = plugin.call_stop() {
                    log::emit(log::Ev::PluginError {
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

    /// 停止：先发 CtlMsg::Stop，再递增 epoch 打断阻塞中的插件；超时未退则强杀线程（epoch 二次）。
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
            match h.join_timeout(timeout) {
                Ok(Ok(_)) => true,
                Ok(Err(_)) => false,
                Err(_) => false,
            }
        })
        .await
        .unwrap_or(false);
        if !joined {
            // 仍未退：再 bump 一次 epoch（下一次 wasm 触碰即 trap），记日志不强行 abort
            engine::bump_epoch();
            log::emit(log::Ev::PluginError {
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
            .map(|mb| mb.push_event(json))
            .is_some()
    }

    /// 记录框架日志到环形缓冲（供插件 query_log scope=framework 查询）
    pub fn push_framework_log(&self, entry: serde_json::Value) {
        let mut ring = self.log_ring.lock().unwrap();
        ring.push_back(entry.clone());
        while ring.len() > LOG_MEM_LIMIT { ring.pop_front(); }
        let mut g = recent_logs().unwrap().lock().unwrap();
        g.push_back(entry);
        while g.len() > LOG_MEM_LIMIT { g.pop_front(); }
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

/// JoinHandle 超时等待扩展（std 的 JoinHandle 没有 timeout join；用 try_wait 轮询兜底）
trait JoinTimeout<T> {
    fn join_timeout(self, timeout: Duration) -> std::thread::Result<T>;
}

impl<T> JoinTimeout<T> for std::thread::JoinHandle<T> {
    fn join_timeout(self, timeout: Duration) -> std::thread::Result<T> {
        // std 无原生超时 join：轮询 is_finished + 短睡；超时返回 Err 语义由调用方处理。
        let deadline = std::time::Instant::now() + timeout;
        let mut h = Some(self);
        loop {
            let handle = h.as_ref().unwrap();
            // 利用 is_finished 轮询（1ms 精度足够；退出应远快于超时）
            if handle.is_finished() {
                return h.take().unwrap().join();
            }
            if std::time::Instant::now() >= deadline {
                return Err("join 超时".into());
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}
