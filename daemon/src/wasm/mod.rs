//! Wasm 插件运行器（纯 Wasm，子进程插件模型已废弃）。
//!
//! 组件：
//! - abi.rs    : 跨边界类型（UMO / 收发组件大小写 / 事件信封 / 存储信封 / 查询条件）
//! - engine.rs : 全局 Engine + Module 编译缓存 + 一插件一 Store（真卸载单元）
//! - host.rs   : 宿主注入的 host_* 函数（订阅/发消息/配置/KV/日志/bus/控制/进程/危险exec）
//!
//! 控制接口（WS/mlbotctl）保留，见 daemon 的 ws.rs / server.rs；本模块只负责插件运行载体。

pub mod abi;
pub mod engine;
pub mod host;
pub mod registry;
pub mod store_query;
pub mod outbound;
pub mod router;
pub mod services;
pub mod uds_tunnels;

pub use engine::{ModuleCache, WasmPlugin}; // re-export
pub use host::{HostServices, HostState, PluginMailbox};
pub use router::Router;
pub use services::RealServices;
pub use uds_tunnels::UdsTunnels;
pub use registry::{mailbox_of, all_plugin_names, register_mailbox, unregister_mailbox, CtlMsg};
