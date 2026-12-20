//! 流式插件安装：控制走 WS 文本帧，归档走 WS 二进制帧。
//!
//! 二进制帧 payload = 16 字节裸 UUID + 归档字节；UUID 对应 begin 时下发的会话。
//! 一个 WS binary message 承载一次完整安装（tungstenite 已重组分片）。
//!
//! - tar / tar.gz：字节流经有界 channel -> gzip -> tar，逐 entry 校验后写入 staging。
//! - zip：字节流先落 staging 内的临时文件，再逐 entry 校验解压（zip 目录在尾部，无法纯流式）。
//! - 结束由 install_end 文本帧提交；二次校验 gzip CRC / tar EOF / sha256 / manifest。
//! - staging 在 plugins_dir/.staging/<session>，最终由 install::finalize_install 原子切换。

use crate::proto::{
    Envelope, InstallBegin, InstallError, InstallProgress,
};
use dashmap::DashMap;
use flate2::read::GzDecoder;
use sha2::{Digest, Sha256};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskCtx, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::io::SyncIoBridge;

/// 本轮支持的编码（大小写敏感，白名单）。
pub const ENCODINGS: [&str; 3] = ["tar", "tar.gz", "zip"];

#[derive(Debug, Clone)]
pub struct InstallLimits {
    /// 压缩字节上限（二进制帧总长）
    pub max_compressed: u64,
    /// 解压后总字节上限（防 gzip 炸弹）
    pub max_uncompressed: u64,
    /// 单 entry 解压后字节上限
    pub max_entry_size: u64,
    /// entry 数上限
    pub max_entries: u64,
    /// 每会话缓冲块数（每块即一个二进制帧，单帧上限见 codec）
    pub queue_chunks: usize,
    /// 并发安装会话上限
    pub max_sessions: usize,
    /// 握手后无二进制帧的超时
    pub idle_timeout: Duration,
    /// 会话总超时
    pub total_timeout: Duration,
}

impl Default for InstallLimits {
    fn default() -> Self {
        Self {
            max_compressed: 256 * 1024 * 1024,
            max_uncompressed: 1024 * 1024 * 1024,
            max_entry_size: 256 * 1024 * 1024,
            max_entries: 4096,
            queue_chunks: 4,
            max_sessions: 4,
            idle_timeout: Duration::from_secs(60),
            total_timeout: Duration::from_secs(15 * 60),
        }
    }
}

#[derive(Debug, Clone)]
pub struct InstallFailure {
    pub code: String,
    pub msg: String,
}

impl InstallFailure {
    fn new(code: &str, msg: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            msg: msg.into(),
        }
    }
}

/// 交给解包线程progress发送器：直接向连接写 InstallProgress 文本帧。
type OutTx = mpsc::Sender<Envelope>;

enum Chunk {
    Data(Vec<u8>),
    End,
    Abort,
}

struct Session {
    owner: u64,
    meta: InstallBegin,
    session_hex: String,
    tx: mpsc::Sender<Chunk>,
    staging: PathBuf,
    created: Instant,
    last_activity: Instant,
    sha: Arc<std::sync::Mutex<Sha256>>,
    compressed_total: u64,
    saw_binary: bool,
    /// 下一个期望的分片序号（严格递增，从 0 开始）；raw 模式恒为收到的帧数。
    expected_seq: u32,
    /// 是否已收到 FIN 分片；commit 前必须为 true。
    saw_fin: bool,
    out: OutTx,
    // oneshot::Receiver 非 Sync，包一层 Mutex 才能让 Session（进而 DashMap/InstallManager）跨线程共享。
    result: std::sync::Mutex<oneshot::Receiver<std::result::Result<PathBuf, InstallFailure>>>,
    _permit: Arc<OwnedSemaphorePermit>,
}

/// 全局安装会话表。跨连接共享（但会话绑定发起连接 owner，别的连接无法提交/喂数据）。
pub struct InstallManager {
    sessions: DashMap<[u8; 16], Session>,
    limits: InstallLimits,
    plugins_dir: PathBuf,
    semaphore: Arc<Semaphore>,
}

impl InstallManager {
    pub fn new(plugins_dir: PathBuf, limits: InstallLimits) -> Self {
        let max = limits.max_sessions;
        Self {
            sessions: DashMap::new(),
            limits,
            plugins_dir,
            semaphore: Arc::new(Semaphore::new(max)),
        }
    }

    /// begin：鉴权与白名单校验通过后创建会话，返回 16 字节裸 UUID。
    pub async fn begin(
        self: &Arc<Self>,
        meta: InstallBegin,
        owner: u64,
        out: OutTx,
    ) -> std::result::Result<[u8; 16], InstallFailure> {
        if !ENCODINGS.contains(&meta.encoding.as_str()) {
            return Err(InstallFailure::new(
                "bad_encoding",
                format!("不支持的编码 {}，支持：{}", meta.encoding, ENCODINGS.join("/")),
            ));
        }
        if meta.framing != "seq" && meta.framing != "raw" {
            return Err(InstallFailure::new(
                "bad_request",
                format!("不支持的 framing {}，支持：seq/raw", meta.framing),
            ));
        }
        if let Some(n) = meta.compressed_size {
            if n > self.limits.max_compressed {
                return Err(InstallFailure::new("too_large", "声明的压缩大小超过上限"));
            }
        }
        if let Some(n) = meta.uncompressed_size {
            if n > self.limits.max_uncompressed {
                return Err(InstallFailure::new("too_large", "声明的解压大小超过上限"));
            }
        }
        if let Some(h) = meta.sha256.as_deref() {
            if !is_hex_sha256(h) {
                return Err(InstallFailure::new("bad_request", "sha256 必须是 64 位 hex"));
            }
        }

        let permit = match Arc::clone(&self.semaphore).try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                return Err(InstallFailure::new(
                    "too_many_sessions",
                    "并发安装数已达上限",
                ))
            }
        };

        let id_bytes = *uuid::Uuid::new_v4().as_bytes();
        let session_hex = hex::encode(id_bytes);
        let staging = self.plugins_dir.join(".staging").join(&session_hex);
        if let Err(e) = std::fs::remove_dir_all(&staging) {
            if e.kind() != io::ErrorKind::NotFound {
                return Err(InstallFailure::new("io", format!("清理 staging 失败: {e}")));
            }
        }
        if let Err(e) = std::fs::create_dir_all(staging.join("content")) {
            return Err(InstallFailure::new("io", format!("创建 staging 失败: {e}")));
        }

        let (tx, rx) = mpsc::channel(self.limits.queue_chunks);
        let (done_tx, result) = oneshot::channel();
        let sha = Arc::new(std::sync::Mutex::new(Sha256::new()));
        let now = Instant::now();

        let session = Session {
            owner,
            meta: meta.clone(),
            session_hex: session_hex.clone(),
            tx,
            staging: staging.clone(),
            created: now,
            last_activity: now,
            sha: Arc::clone(&sha),
            compressed_total: 0,
            saw_binary: false,
            expected_seq: 0,
            saw_fin: false,
            out: out.clone(),
            result: std::sync::Mutex::new(result),
            _permit: Arc::new(permit),
        };
        self.sessions.insert(id_bytes, session);

        // 解包任务：channel -> AsyncRead -> SyncIoBridge -> 阻塞解包 + 落盘 + 原子切换。
        // done_tx 交给解包任务；Session 只留 result 供 commit 等待。
        let limits = self.limits.clone();
        let plugins_dir = self.plugins_dir.clone();
        let meta_run = meta.clone();
        let out_run = out.clone();
        let hex_run = session_hex.clone();
        let staging_run = staging.clone();
        tokio::task::spawn_blocking(move || {
            let result = run_unpack(
                rx,
                staging_run,
                plugins_dir,
                limits,
                meta_run,
                out_run,
                hex_run,
            );
            let _ = done_tx.send(result);
        });

        Ok(id_bytes)
    }

    /// 喂入一个二进制帧（已剥掉 16B UUID）。按 begin 声明的 framing 解析：
    /// - seq: payload = [4B seq BE][1B flags][chunk]，bit0(flags)=FIN，序号严格递增。
    /// - raw: payload 即整块归档，只允许一帧，隐含 FIN。
    pub async fn feed(
        &self,
        id_bytes: [u8; 16],
        owner: u64,
        payload: &[u8],
    ) -> std::result::Result<(), InstallFailure> {
        let mut s = self
            .sessions
            .get_mut(&id_bytes)
            .ok_or_else(|| InstallFailure::new("bad_session", "会话不存在或已结束"))?;
        if s.owner != owner {
            return Err(InstallFailure::new("bad_session", "会话不属于本连接"));
        }
        if s.saw_fin {
            return Err(InstallFailure::new("bad_seq", "FIN 之后不再接受分片"));
        }
        let framing = s.meta.framing.clone();

        let (seq, fin, chunk) = if framing == "raw" {
            if s.saw_binary {
                return Err(InstallFailure::new(
                    "bad_session",
                    "raw 模式只允许一帧；分片请用 framing=seq",
                ));
            }
            if payload.is_empty() {
                return Err(InstallFailure::new("bad_request", "归档帧为空"));
            }
            (0u32, true, payload)
        } else {
            if payload.len() < 5 {
                return Err(InstallFailure::new("bad_request", "seq 分片帧头不足 5 字节"));
            }
            let seq = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            let flags = payload[4];
            if flags & !0x01 != 0 {
                return Err(InstallFailure::new("bad_request", "分片 flags 含未知位"));
            }
            (seq, flags & 0x01 != 0, &payload[5..])
        };

        if seq != s.expected_seq {
            return Err(InstallFailure::new(
                "bad_seq",
                format!("分片序号错乱: 期望 {} 收到 {}", s.expected_seq, seq),
            ));
        }
        if chunk.is_empty() && !fin {
            return Err(InstallFailure::new("bad_request", "非结束分片为空"));
        }
        let n = chunk.len() as u64;
        if s.compressed_total + n > self.limits.max_compressed {
            return Err(InstallFailure::new("too_large", "归档字节数超过上限"));
        }
        if !chunk.is_empty() {
            s.compressed_total += n;
            s.sha.lock().unwrap().update(chunk);
        }
        s.expected_seq = s.expected_seq.wrapping_add(1);
        s.saw_binary = true;
        s.saw_fin = fin;
        s.last_activity = Instant::now();
        let tx = s.tx.clone();
        let data = chunk.to_vec();
        drop(s); // 必须在 await 前释放 DashMap guard（RefMut 非 Send）
        if data.is_empty() {
            return Ok(()); // 仅携带 FIN 的空结束片
        }
        tx.send(Chunk::Data(data))
            .await
            .map_err(|_| InstallFailure::new("internal", "解包任务已退出"))
    }

    /// 提交：等待解包/脚本/切换完成，返回结果目录。
    pub async fn commit(
        &self,
        id_bytes: [u8; 16],
        owner: u64,
        sha_override: Option<&str>,
    ) -> std::result::Result<PathBuf, InstallFailure> {
        let (_, s) = self
            .sessions
            .remove(&id_bytes)
            .ok_or_else(|| InstallFailure::new("bad_session", "会话不存在或已结束"))?;
        if s.owner != owner {
            return Err(InstallFailure::new("bad_session", "会话不属于本连接"));
        }
        if !s.saw_binary {
            return Err(InstallFailure::new("bad_request", "未收到归档二进制帧"));
        }
        if !s.saw_fin {
            return Err(InstallFailure::new(
                "bad_seq",
                "归档未收到 FIN 分片（数据不完整）",
            ));
        }

        // sha256 校验（对归档原始字节）
        let declared = sha_override
            .or(s.meta.sha256.as_deref())
            .map(|x| x.to_ascii_lowercase());
        if let Some(want) = declared {
            let got = hex::encode(s.sha.lock().unwrap().finalize_reset());
            if got != want {
                let _ = std::fs::remove_dir_all(&s.staging);
                return Err(InstallFailure::new(
                    "sha_mismatch",
                    format!("sha256 不符: want={want}, got={got}"),
                ));
            }
        }

        let _ = s.tx.send(Chunk::End).await;
        // 会话已从 DashMap 移除，独占 s，直接取出 receiver。
        // std::sync::Mutex::into_inner() 返回 LockResult<T>，需处理 poison。
        let rx = s.result.into_inner().unwrap_or_else(|e| e.into_inner());
        match rx.await {
            Ok(r) => r,
            Err(_) => Err(InstallFailure::new("internal", "解包任务异常退出")),
        }
    }

    /// 主动中止：删除 staging，会话即失效。
    pub fn abort(&self, id_bytes: [u8; 16], reason: &str) {
        if let Some((_, s)) = self.sessions.remove(&id_bytes) {
            abort_session(s, "aborted", reason);
        }
    }

    /// 启动超时清理任务（每 5 秒扫描）。
    pub fn spawn_reaper(self: Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let now = Instant::now();
                let expired: Vec<[u8; 16]> = self
                    .sessions
                    .iter()
                    .filter(|s| {
                        now.duration_since(s.last_activity) > self.limits.idle_timeout
                            || now.duration_since(s.created) > self.limits.total_timeout
                    })
                    .map(|s| *s.key())
                    .collect();
                for key in expired {
                    if let Some((_, s)) = self.sessions.remove(&key) {
                        abort_session(s, "timeout", "安装会话超时");
                    }
                }
            }
        })
    }
}

fn abort_session(s: Session, code: &str, msg: &str) {
    let _ = s.tx.try_send(Chunk::Abort);
    let _ = std::fs::remove_dir_all(&s.staging);
    // blocking 线程/同步上下文：用 try_send 避免阻塞；队列满则丢弃该错误帧（会话已失效）。
    let _ = s.out.try_send(Envelope::InstallError(InstallError {
        r#type: "install_error".into(),
        id: s.meta.id.clone(),
        session: s.session_hex.clone(),
        code: code.to_string(),
        msg: msg.to_string(),
    }));
}

fn is_hex_sha256(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// 把 mpsc 字节流适配成 AsyncRead，供 SyncIoBridge 转成阻塞 Read。
struct ChunkReader {
    rx: mpsc::Receiver<Chunk>,
    buf: Vec<u8>,
    pos: usize,
    ended: bool,
}

impl AsyncRead for ChunkReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskCtx<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.pos < this.buf.len() {
                let n = this.buf.len() - this.pos;
                let n = n.min(buf.remaining());
                buf.put_slice(&this.buf[this.pos..this.pos + n]);
                this.pos += n;
                return Poll::Ready(Ok(()));
            }
            if this.ended {
                return Poll::Ready(Ok(()));
            }
            match Pin::new(&mut this.rx).poll_recv(cx) {
                Poll::Ready(Some(Chunk::Data(v))) => {
                    this.buf = v;
                    this.pos = 0;
                }
                Poll::Ready(Some(Chunk::End)) | Poll::Ready(Some(Chunk::Abort)) | Poll::Ready(None) => {
                    this.ended = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// 阻塞侧限额 Reader：统计已读（解压后）字节，超限即报错。
struct LimitReader<R> {
    inner: R,
    limit: u64,
    total: Arc<std::sync::atomic::AtomicU64>,
}

impl<R: Read> LimitReader<R> {
    fn new(inner: R, limit: u64) -> Self {
        Self::new_with(inner, limit, Arc::new(std::sync::atomic::AtomicU64::new(0)))
    }

    fn new_with(
        inner: R,
        limit: u64,
        total: Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self { inner, limit, total }
    }

    fn total(&self) -> u64 {
        self.total.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl<R: Read> Read for LimitReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let cur = self.total();
        let left = self.limit.saturating_sub(cur);
        if left == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "解压后总字节数超过上限",
            ));
        }
        let take = buf.len().min(left as usize);
        let n = self.inner.read(&mut buf[..take])?;
        self.total
            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(n)
    }
}

/// 进度发送器：仅在百分比变化时发帧，避免刷屏。
struct Progress {
    out: OutTx,
    id: String,
    session: String,
    last: Option<u8>,
}

impl Progress {
    fn emit(&mut self, phase: &str, percent: u8) {
        if self.last == Some(percent) {
            return;
        }
        self.last = Some(percent);
        // blocking 解包线程：try_send 防止背压卡死；满则跳过该百分比（下一个变化会补上）。
        let _ = self.out.try_send(Envelope::InstallProgress(InstallProgress {
            r#type: "install_progress".into(),
            id: self.id.clone(),
            session: self.session.clone(),
            phase: phase.to_string(),
            percent,
        }));
    }
}

// ---- 阻塞侧解包实现 ----

/// 在 spawn_blocking 里运行：流式解包 -> manifest 校验 -> 安装脚本 -> 原子切换。
fn run_unpack(
    rx: mpsc::Receiver<Chunk>,
    staging: PathBuf,
    plugins_dir: PathBuf,
    limits: InstallLimits,
    meta: InstallBegin,
    out: OutTx,
    session_hex: String,
) -> std::result::Result<PathBuf, InstallFailure> {
    let reader = ChunkReader {
        rx,
        buf: Vec::new(),
        pos: 0,
        ended: false,
    };
    let bridge = SyncIoBridge::new(reader);
    let content_root = staging.join("content");
    let mut progress = Progress {
        out: out.clone(),
        id: meta.id.clone(),
        session: session_hex.clone(),
        last: None,
    };

    let unpacked = match meta.encoding.as_str() {
        "tar" => extract_tar(bridge, &content_root, &limits, &meta, &mut progress),
        "tar.gz" => extract_targz(bridge, &content_root, &limits, &meta, &mut progress),
        "zip" => extract_zip_stream(
            bridge,
            &staging,
            &content_root,
            &limits,
            &meta,
            &mut progress,
        ),
        _ => Err(InstallFailure::new("bad_encoding", "不支持的编码")),
    };
    if let Err(e) = unpacked {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(e);
    }

    // manifest 校验：内容根目录必须可定位到 manifest。插件身份完全以包内 manifest 为准，
    // 控制端不声明 id（文件名推断不可靠，无意义）。
    let manifest_path = crate::install::locate_manifest(&content_root).ok_or_else(|| {
        InstallFailure::new("bad_tar", "包内未找到 manifest.toml（根目录或 general/ 下）")
    })?;
    let manifest = crate::config::Manifest::load_from_file(&manifest_path).map_err(|e| {
        InstallFailure::new("bad_tar", format!("manifest 解析失败: {e}"))
    })?;

    // 脚本 + 移动：把 install.rs 的阶段进度映射为整体 71..=100。
    let into = meta.into.as_ref().map(PathBuf::from);
    let mut reporter = |phase: &str, pct: u8| {
        let mapped = match phase {
            "run_script" => 71u16 + (pct as u16) * 19 / 100,
            "move_files" => 90u16 + (pct as u16) * 10 / 100,
            _ => pct as u16,
        };
        progress.emit(phase, mapped.min(100) as u8);
    };
    let dir = crate::install::finalize_install(
        &content_root,
        &plugins_dir,
        into,
        &manifest,
        &mut reporter,
    )
    .map_err(|e| InstallFailure::new("io", format!("安装落盘失败: {e:#}")))?;

    let _ = std::fs::remove_dir_all(&staging);
    Ok(dir)
}

fn unpack_percent(bytes: u64, meta: &InstallBegin, limits: &InstallLimits) -> u8 {
    let denom = meta.uncompressed_size.unwrap_or(limits.max_uncompressed).max(1);
    (bytes.saturating_mul(70) / denom).min(70) as u8
}

fn extract_targz<R: Read>(
    reader: R,
    content_root: &Path,
    limits: &InstallLimits,
    meta: &InstallBegin,
    progress: &mut Progress,
) -> std::result::Result<(), InstallFailure> {
    let shared = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut compressed = LimitReader::new_with(reader, limits.max_compressed, shared.clone());
    {
        let gz = GzDecoder::new(&mut compressed);
        let mut limited = LimitReader::new_with(gz, limits.max_uncompressed, shared.clone());
        {
            let mut ar = tar::Archive::new(&mut limited);
            let mut count = 0u64;
            let entries = ar.entries().map_err(|e| {
                InstallFailure::new("bad_tar", format!("读取 tar 条目失败: {e}"))
            })?;
            for entry in entries {
                let mut entry = entry.map_err(|e| {
                    InstallFailure::new("bad_tar", format!("解析 tar 条目失败: {e}"))
                })?;
                count += 1;
                if count > limits.max_entries {
                    return Err(InstallFailure::new("too_many_entries", "tar entry 数超限"));
                }
                process_tar_entry(&mut entry, content_root, limits)?;
                progress.emit("unpack", unpack_percent(shared.load(std::sync::atomic::Ordering::Relaxed), meta, limits));
            }
        }
        // 消费 gzip 剩余输出：GzDecoder 读到 EOF 时会校验 CRC32 / ISIZE。
        io::copy(&mut limited, &mut io::sink()).map_err(|e| {
            InstallFailure::new("bad_gzip", format!("gzip 校验失败（CRC 或截断）: {e}"))
        })?;
        progress.emit("unpack", unpack_percent(shared.load(std::sync::atomic::Ordering::Relaxed), meta, limits));
    }
    // gzip 流之后不允许有多余数据。
    let mut tail = Vec::new();
    let tail_n = compressed.read_to_end(&mut tail).map_err(|e| {
        InstallFailure::new("bad_gzip", format!("读取 gzip 尾部失败: {e}"))
    })?;
    if tail_n > 0 {
        return Err(InstallFailure::new("bad_gzip", "gzip 流之后存在多余字节"));
    }
    Ok(())
}

fn extract_tar<R: Read>(
    reader: R,
    content_root: &Path,
    limits: &InstallLimits,
    meta: &InstallBegin,
    progress: &mut Progress,
) -> std::result::Result<(), InstallFailure> {
    let shared = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut limited = LimitReader::new_with(reader, limits.max_uncompressed, shared.clone());
    {
        let mut ar = tar::Archive::new(&mut limited);
        let mut count = 0u64;
        let entries = ar.entries().map_err(|e| {
            InstallFailure::new("bad_tar", format!("读取 tar 条目失败: {e}"))
        })?;
        for entry in entries {
            let mut entry = entry.map_err(|e| {
                InstallFailure::new("bad_tar", format!("解析 tar 条目失败: {e}"))
            })?;
            count += 1;
            if count > limits.max_entries {
                return Err(InstallFailure::new("too_many_entries", "tar entry 数超限"));
            }
            process_tar_entry(&mut entry, content_root, limits)?;
            progress.emit("unpack", unpack_percent(shared.load(std::sync::atomic::Ordering::Relaxed), meta, limits));
        }
    }
    // 消费 tar 尾部填充；两个零块 EOF 已由 tar::Archive 校验。
    io::copy(&mut limited, &mut io::sink()).map_err(|e| {
        InstallFailure::new("bad_tar", format!("tar 尾部校验失败: {e}"))
    })?;
    Ok(())
}

fn process_tar_entry<R: Read>(
    entry: &mut tar::Entry<'_, R>,
    content_root: &Path,
    limits: &InstallLimits,
) -> std::result::Result<(), InstallFailure> {
    let kind = entry.header().entry_type();
    if !kind.is_file() && !kind.is_dir() {
        return Err(InstallFailure::new(
            "bad_path",
            format!("拒绝归档中的特殊文件类型 {:?}", kind),
        ));
    }
    let path = entry
        .path()
        .map_err(|e| InstallFailure::new("bad_tar", format!("entry 路径非法: {e}")))?;
    let rel = safe_rel(&path)?;
    let out = content_root.join(rel);

    if kind.is_dir() {
        std::fs::create_dir_all(&out)
            .map_err(|e| InstallFailure::new("io", format!("创建目录失败: {e}")))?;
        return Ok(());
    }
    if entry.size() > limits.max_entry_size {
        return Err(InstallFailure::new("too_large", "单 entry 声明大小超限"));
    }
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| InstallFailure::new("io", format!("创建父目录失败: {e}")))?;
    }
    let mut file = std::fs::File::create(&out)
        .map_err(|e| InstallFailure::new("io", format!("创建文件失败: {e}")))?;
    let mut limited = LimitReader::new(entry, limits.max_entry_size);
    io::copy(&mut limited, &mut file)
        .map_err(|e| InstallFailure::new("too_large", format!("写入 entry 失败/超限: {e}")))?;
    // 权限规范化：不照搬归档元数据。安装脚本由 install.rs 在执行前显式赋可执行位。
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o644));
    }
    Ok(())
}

/// zip 无法纯流式（目录在尾部）：先落 staging 临时文件，再逐 entry 校验解压。
fn extract_zip_stream<R: Read>(
    reader: R,
    staging: &Path,
    content_root: &Path,
    limits: &InstallLimits,
    meta: &InstallBegin,
    progress: &mut Progress,
) -> std::result::Result<(), InstallFailure> {
    let shared = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut compressed = LimitReader::new_with(reader, limits.max_compressed, shared.clone());
    let zip_path = staging.join("_package.zip");
    {
        let mut file = std::fs::File::create(&zip_path)
            .map_err(|e| InstallFailure::new("io", format!("创建临时 zip 失败: {e}")))?;
        io::copy(&mut compressed, &mut file)
            .map_err(|e| InstallFailure::new("bad_zip", format!("写入临时 zip 失败/超限: {e}")))?;
    }
    let file = std::fs::File::open(&zip_path)
        .map_err(|e| InstallFailure::new("bad_zip", format!("打开临时 zip 失败: {e}")))?;
    let mut archive = zip::ZipArchive::new(file)
        .map_err(|e| InstallFailure::new("bad_zip", format!("解析 zip 失败: {e}")))?;
    if archive.len() as u64 > limits.max_entries {
        return Err(InstallFailure::new("too_many_entries", "zip entry 数超限"));
    }
    let mut total = 0u64;
    for i in 0..archive.len() {
        let mut entry = archive
            .by_index(i)
            .map_err(|e| InstallFailure::new("bad_zip", format!("读取 zip entry 失败: {e}")))?;
        let enclosed = entry
            .enclosed_name()
            .ok_or_else(|| InstallFailure::new("bad_path", "zip entry 路径逃逸"))?
            .to_path_buf();
        let rel = safe_rel(&enclosed)?;
        let out = content_root.join(rel);
        if entry.is_dir() {
            std::fs::create_dir_all(&out)
                .map_err(|e| InstallFailure::new("io", format!("创建目录失败: {e}")))?;
        } else {
            if entry.size() > limits.max_entry_size {
                return Err(InstallFailure::new("too_large", "单 entry 声明大小超限"));
            }
            if let Some(parent) = out.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| InstallFailure::new("io", format!("创建父目录失败: {e}")))?;
            }
            let mut file = std::fs::File::create(&out)
                .map_err(|e| InstallFailure::new("io", format!("创建文件失败: {e}")))?;
            let mut limited = LimitReader::new(&mut entry, limits.max_entry_size);
            let n = io::copy(&mut limited, &mut file).map_err(|e| {
                InstallFailure::new("too_large", format!("写入 zip entry 失败/超限: {e}"))
            })?;
            total = total.saturating_add(n);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o644));
            }
        }
        progress.emit("unpack", unpack_percent(total, meta, limits));
    }
    let _ = std::fs::remove_file(&zip_path);
    Ok(())
}

/// 只接受相对普通路径片段：拒绝绝对路径、父目录、盘符、反斜杠、空字节。
fn safe_rel(path: &Path) -> std::result::Result<PathBuf, InstallFailure> {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(s) => {
                let seg = s.to_string_lossy();
                if seg.is_empty()
                    || seg == "."
                    || seg == ".."
                    || seg.contains('\\')
                    || seg.contains(':')
                    || seg.contains('\0')
                {
                    return Err(InstallFailure::new(
                        "bad_path",
                        format!("归档内含非法路径片段: {seg}"),
                    ));
                }
                out.push(seg.as_ref());
            }
            Component::CurDir => {}
            _ => {
                return Err(InstallFailure::new(
                    "bad_path",
                    format!("归档路径必须是相对路径: {}", path.display()),
                ))
            }
        }
    }
    if out.as_os_str().is_empty() {
        return Err(InstallFailure::new("bad_path", "归档 entry 路径为空"));
    }
    Ok(out)
}
