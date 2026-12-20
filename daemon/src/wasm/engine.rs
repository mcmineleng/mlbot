//! Wasm 运行器核心：Engine（全局唯一）+ Module 编译缓存 + 每插件一个 Store（真卸载单元）。
//!
//! 硬门槛对齐：
//! - JIT（Cranelift，实验期） / AOT（`wasmtime compile` 预编译 .cwasm，将来切，不换引擎）。
//! - 一插件一 Store：`drop(Store)` 即回收该插件所有 wasm 内存/实例/全局 —— 官方明确 Store 无 GC、
//!   drop 即释放，这就是我们要的“真卸载 / 真 restart”。
//! - 安全只针对“插件缺陷”（内存越界、死循环、栈溢出 → 转 Trap，不传播为宿主 panic），
//!   不针对权限：filesystem / sockets / env 全授予（见 host.rs 的 WasiCtx 配置）。
//!
//! 子进程插件模型已废弃：本模块是唯一的插件运行载体。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::{anyhow, Context, Result};
use wasmtime::{Config, Engine, Instance, Module, Store, TypedFunc};

use super::host::HostState;
use super::registry::mailbox_of;

/// 全局唯一 Engine（内含 JIT 编译器 + 可选编译缓存）。进程级复用。
fn global_engine() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(|| {
        let mut cfg = Config::new();
        cfg.cranelift_opt_level(wasmtime::OptLevel::Speed);
        // 编译缓存：AOT 产物/编译结果跨 restart 复用（实验期 JIT 也会缓存翻译结果）
        cfg.cache_config_load_default().ok();
        // 安全：对“插件缺陷”设防（不代表权限管控）
        cfg.consume_fuel(false); // 实验期先不强制 fuel；用 epoch 中断更省
        cfg.epoch_interruption(true); // 死循环可被打断
        cfg.max_wasm_stack(1 << 20); // 1MB 调用栈上限，防栈爆
        // WASI 预览2 / 组件模型
        cfg.wasm_component_model(true);
        Engine::new(&cfg).expect("创建 wasmtime Engine 失败")
    })
}

/// 全局 epoch：每次 stop 递增，阻塞在 wasm 里的插件下次触碰代码即 Trap。
pub static GLOBAL_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

pub fn bump_epoch() {
    GLOBAL_EPOCH.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    wasmtime::Engine::increment_epoch(global_engine());
}

/// 编译后的 Module 缓存：plugin 名 -> Module。restart 不重编译，只重新 instantiate。
#[derive(Clone, Default)]
pub struct ModuleCache {
    inner: Arc<Mutex<HashMap<String, Module>>>,
}

impl ModuleCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// 从 .wasm 路径编译并缓存；已缓存则直接返回。
    pub fn get_or_compile(&self, name: &str, wasm_path: &Path) -> Result<Module> {
        if let Some(m) = self.inner.lock().unwrap().get(name) {
            return Ok(m.clone());
        }
        let bytes = std::fs::read(wasm_path)
            .with_context(|| format!("读取 wasm 文件失败: {}", wasm_path.display()))?;
        let module = Module::from_binary(global_engine(), &bytes)
            .context("编译 wasm 模块失败（JIT）")?;
        self.inner.lock().unwrap().insert(name.to_string(), module.clone());
        Ok(module)
    }

    /// AOT：从预编译 .cwasm 反序列化（将来切换用，接口先备好）
    pub fn get_or_deserialize_aot(&self, name: &str, cwasm_path: &Path) -> Result<Module> {
        if let Some(m) = self.inner.lock().unwrap().get(name) {
            return Ok(m.clone());
        }
        let bytes = std::fs::read(cwasm_path)
            .with_context(|| format!("读取 .cwasm 失败: {}", cwasm_path.display()))?;
        // unsafe: 反序列化要求字节来自可信的本地预编译产物
        let module = unsafe { Module::deserialize(global_engine(), &bytes) }
            .context("反序列化 AOT .cwasm 失败")?;
        self.inner.lock().unwrap().insert(name.to_string(), module.clone());
        Ok(module)
    }

    pub fn drop_module(&self, name: &str) {
        self.inner.lock().unwrap().remove(name);
    }
}

/// 一个正在运行的插件：一插件一 Store（真卸载单元）。
/// drop 这个 WasmPlugin（进而 drop Store）即把插件的 wasm 内存/实例全部回收。
pub struct WasmPlugin {
    pub name: String,
    store: Store<HostState>,
    instance: Instance,
    /// 缓存常用导出函数句柄（编译期静态签名检查）
    main_fn: Option<TypedFunc<(i64,i32), i32>>,
    stop_fn: Option<TypedFunc<(), ()>>,
    reload_fn: Option<TypedFunc<(), i32>>,
}

impl WasmPlugin {
    /// 用给定 Module + 宿主状态实例化一个新插件（=一次 start / restart）。
    pub fn instantiate(name: &str, module: &Module, host: HostState) -> Result<Self> {
        // WASI 已放入 HostState.wasi，经 linker 闭包访问（wasmtime 28 无 store.set_wasi）
        let mut store = Store::new(module.engine(), host);
        store.epoch_deadline_trap(); // 配合 epoch 中断死循环
        store.set_epoch_deadline(1);

        // 组装 imports：WASI + 宿主自定义 host_* 函数
        let mut linker = wasmtime::Linker::<HostState>::new(module.engine());
        // core wasm（preview1）WASI：用 preview1 专用注入，不能走 component-model 的 add_to_linker_sync
        wasmtime_wasi::preview1::add_to_linker_sync(&mut linker, |s: &mut HostState| &mut s.wasi)
            .context("注入 WASI(preview1) 到 linker 失败")?;
        super::host::register_host_functions(&mut linker)
            .context("注入 host_* 函数到 linker 失败")?;

        let instance = linker
            .instantiate(&mut store, module)
            .context("实例化 wasm 插件失败（import 不满足？）")?;

        let main_fn = instance.get_typed_func(&mut store, "plugin_main").ok();
        let stop_fn = instance.get_typed_func(&mut store, "plugin_stop").ok();
        let reload_fn = instance.get_typed_func(&mut store, "plugin_reload").ok();

        // 把 self 的 store 里 HostState 记一下插件名
        store.data_mut().plugin_name = name.to_string();

        Ok(Self {
            name: name.to_string(),
            store,
            instance,
            main_fn,
            stop_fn,
            reload_fn,
        })
    }

    /// 带宿主服务/路由/UDS/邮箱/控制通道实例化（plugin.rs 用）。
    pub fn instantiate_with_services(
        module: &Module,
        name: &str,
        wasi: wasmtime_wasi::preview1::WasiP1Ctx,
        services: super::host::SharedServices,
        router: crate::wasm::Router,
        uds: crate::wasm::UdsTunnels,
        mailbox: super::host::PluginMailbox,
        ctl_rx: super::host::SharedCtlRx,
    ) -> Result<Self> {
        let host = HostState::with_services(name, wasi, services, router, uds, mailbox, ctl_rx);
        Self::instantiate(name, module, host)
    }

    /// 调 plugin_main（阻塞主逻辑）。返回值/Trap 由调用方处理。
    pub fn call_main(&mut self, cmdline: &str) -> Result<i32> {
        let Some(ref f) = self.main_fn else {
            return Ok(0); // 没导出 main 视为空插件，正常
        };
        // SDK: plugin_main(ptr,len)->i32；cmdline 为空时直接传 0/0
        let (ptr, len) = if cmdline.is_empty() {
            (0i64, 0i32)
        } else {
            let p = super::host::write_bytes_to_store(&mut self.store, &self.instance, cmdline.as_bytes())?;
            (p as i64, cmdline.len() as i32)
        };
        f.call(&mut self.store, (ptr, len))
            .context("plugin_main 调用失败(可能 trap)")
    }

    /// 调 plugin_stop：插件应置停止标志，使 main 尽快返回。
    pub fn call_stop(&mut self) -> Result<()> {
        match self.stop_fn {
            Some(ref f) => f.call(&mut self.store, ()).context("plugin_stop 调用失败"),
            None => Ok(()),
        }
    }

    /// 调 plugin_reload：插件自定义重载（配置等），不碰代码。
    pub fn call_reload(&mut self) -> Result<i32> {
        match self.reload_fn {
            Some(ref f) => f.call(&mut self.store, ()).context("plugin_reload 调用失败"),
            None => Ok(0),
        }
    }

    /// 投递事件：调插件导出的 plugin_event_message / plugin_event_command / plugin_event_log。
    pub fn dispatch_event(&mut self, json: &str) -> Result<()> {
        match mailbox_of(&self.name) {
            Some(mb) => { mb.push_event(json.to_string()); Ok(()) }
            None => Err(anyhow!("插件 {} 未运行或邮箱已注销", self.name)),
        }
    }

    fn call_with_str(&mut self, _f: TypedFunc<(i64, i32), ()>, _s: &str) -> Result<()> {
        // TODO: 通过插件导出的 malloc 分配线性内存、写入字节、传 ptr/len。
        Ok(())
    }

    pub fn store_mut(&mut self) -> &mut Store<HostState> {
        &mut self.store
    }

    pub fn host_state(&self) -> &HostState {
        self.store.data()
    }

    pub fn host_state_mut(&mut self) -> &mut HostState {
        self.store.data_mut()
    }
}

/// 插件目录解析：定位 .wasm 产物。实验期约定 <plugin_dir>/plugin.wasm。
pub fn resolve_wasm_path(plugin_dir: &Path) -> PathBuf {
    plugin_dir.join("plugin.wasm")
}
