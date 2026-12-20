//! UDS 隧道句柄分配器。
//!
//! WASI 原生不支持 Unix Domain Socket，故 UDS 走“宿主持有真连接、插件拿整数句柄”的隧道模型。
//! 本类型只负责分配/回收句柄；真正的 `UnixStream` 由 host.rs 的 `uds_streams()` 表持有。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Clone, Default)]
pub struct UdsTunnels {
    next: Arc<AtomicU64>,
}

impl UdsTunnels {
    pub fn new() -> Self {
        // 句柄从 1 起（0 留给“无效句柄”语义，host 侧返回 -1 表示失败）
        Self { next: Arc::new(AtomicU64::new(1)) }
    }

    /// 分配一个新句柄（连接建立成功后调用）。
    pub fn open(&self, _path: &str) -> u64 {
        self.next.fetch_add(1, Ordering::SeqCst)
    }

    /// 回收句柄。真正的 UnixStream 由 host.rs 的 uds_streams() 表移除，
    /// 这里仅保留对称的生命周期钩子（未来若需在隧道层做清理可在此扩展）。
    pub fn close(&self, _h: u64) {}
}
