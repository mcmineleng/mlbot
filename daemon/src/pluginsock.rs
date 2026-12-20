//! 插件 UDS 分配器（反向代理模式）。
//!
//! 流程：
//!   1. 插件注册时若声明 http/ws 能力，框架在
//!      `<connect.global.socketdir>/plugins/<id>/<uuid>.sock` 生成一个**独占路径**，
//!      通过 register_ok.http_sock 下发给插件。
//!   2. 框架**不绑定**这个路径，只保证它当前没有文件/没被占用（尝试 bind 一次探测后立刻释放）。
//!   3. 插件自己在该路径上 bind UDS，起 HTTP（及 WS）服务。
//!   4. 插件发 `http_ready` 控制帧告诉框架「我绑好了」，框架记录后才会连过去转发。
//!
//! 只支持 UDS：不允许 TCP，不允许 unix:fd:N。

use std::path::{Path, PathBuf};
use std::sync::Arc;

use dashmap::DashMap;
use tokio::net::UnixListener;
use uuid::Uuid;

/// 一个插件的就绪记录。
#[derive(Debug, Clone)]
pub struct PluginSock {
    pub id: String,
    pub sock: String,
    pub http: bool,
    pub ws: bool,
}

/// 分配器：路径占用表 + 就绪表。
#[derive(Debug, Clone)]
pub struct PluginSockAlloc {
    dir: PathBuf,
    /// 已分配路径 -> 插件 id（进程内去重，跨进程靠文件是否存在 + bind 探测）
    taken: Arc<DashMap<String, String>>,
    /// 插件 id -> 就绪记录（http_ready 之后才有）
    ready: Arc<DashMap<String, PluginSock>>,
}

impl PluginSockAlloc {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            taken: Arc::new(DashMap::new()),
            ready: Arc::new(DashMap::new()),
        }
    }

    #[allow(dead_code)] // 预留：查询插件 sock 根目录
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// 为一个插件分配独占 UDS 路径。
    /// 重试若干次：路径不能已被本进程分配、不能有残留文件、必须能成功 bind（探测后立刻删除）。
    pub async fn allocate(&self, id: &str) -> anyhow::Result<String> {
        tokio::fs::create_dir_all(self.dir.join("plugins"))
            .await
            .ok();
        let plugin_dir = self.dir.join("plugins").join(safe_name(id));
        tokio::fs::create_dir_all(&plugin_dir).await.ok();

        for _ in 0..16 {
            let name = format!("{}.sock", Uuid::new_v4());
            let path = plugin_dir.join(&name);
            let path_str = path.to_string_lossy().replace('\\', "/");

            if self.taken.contains_key(&path_str) {
                continue;
            }
            // 残留文件先清掉
            if path.exists() {
                let _ = tokio::fs::remove_file(&path).await;
            }
            // 探测：真能 bind 说明路径空闲；bind 成功后立刻释放，交给插件去 bind
            match UnixListener::bind(&path) {
                Ok(_l) => {
                    // 释放 listener，删掉文件
                    drop(_l);
                    let _ = tokio::fs::remove_file(&path).await;
                }
                Err(_) => continue,
            }
            self.taken.insert(path_str.clone(), id.to_string());
            return Ok(path_str);
        }
        anyhow::bail!("为插件 {id} 分配 UDS 路径失败：重试多次仍无可用路径")
    }

    /// 插件发来 http_ready：登记就绪。sock 省略则用此前分配的路径。
    pub fn mark_ready(
        &self,
        id: &str,
        sock: Option<String>,
        caps: &[String],
    ) -> anyhow::Result<PluginSock> {
        let sock = sock
            .filter(|s| !s.is_empty())
            .or_else(|| {
                self.taken
                    .iter()
                    .find(|e| e.value() == id)
                    .map(|e| e.key().clone())
            })
            .ok_or_else(|| {
                anyhow::anyhow!("插件 {id} 尚未分配 UDS 路径，无法就绪（请先注册 http/ws 能力）")
            })?;

        let (http, ws) = if caps.is_empty() {
            (true, true)
        } else {
            (
                caps.iter().any(|c| c == "http"),
                caps.iter().any(|c| c == "ws"),
            )
        };

        let rec = PluginSock {
            id: id.to_string(),
            sock,
            http,
            ws,
        };
        self.ready.insert(id.to_string(), rec.clone());
        Ok(rec)
    }

    pub fn get(&self, id: &str) -> Option<PluginSock> {
        self.ready.get(id).map(|e| e.value().clone())
    }

    /// 插件注销时清理：就绪记录 + 已分配路径 + sock 文件。
    pub async fn drop_plugin(&self, id: &str) {
        self.ready.remove(id);
        let paths: Vec<String> = self
            .taken
            .iter()
            .filter(|e| e.value() == id)
            .map(|e| e.key().clone())
            .collect();
        for p in paths {
            self.taken.remove(&p);
            let _ = tokio::fs::remove_file(&p).await;
        }
    }
}

/// 路径安全化：只保留字母数字与 `_ - .`，其余替换为 `_`。
fn safe_name(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' || ch == '.' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        out.push('_');
    }
    out
}
