//! log / message 落盘存储与查询（NDJSON，append-only，PB 级安全）。
//!
//! 设计口径（与前期讨论对齐）：
//! - 落盘一律 **一行一条 JSON（NDJSON）**，纯 append，永不整体重写；PB 级也不会“重写几小时”。
//! - log：配置 `log.store`（相对 base_dir 或绝对路径），默认就落盘；内存侧另有框架 log 环。
//! - message：
//!   - `message.ram_store` = 缺省/true → 内存环 100 条；false → 关；数字 → 指定条数。
//!   - `message.store` 写了路径 → 真无限落盘（NDJSON）。
//!   - ram_store=false 且开了 store → **直通模式**：一条一 append，内存不留。
//!   - 落盘每行是信封 `{"type":"receive"|"send","data":{...}}`，receive 组件大写、send 小写。
//! - 查询：磁盘 + 内存（框架 log 环 / message 环）按 timestamp 归并；同款匹配条件（QueryCond）。

use std::collections::VecDeque;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use serde_json::Value;

use super::abi::{MsgStoreRecord, QueryCond};

/// 单卷上限：超过则切下一卷（分卷命名 `name.20261220-001.ndjson`）
const VOL_BYTES: u64 = 100 * 1024 * 1024;
/// 内存 message 环默认条数
const RAM_DEFAULT: usize = 100;
const RAM_CAP_MAX: usize = 100_000;

static MSG_RAM: OnceLock<Mutex<VecDeque<MsgStoreRecord>>> = OnceLock::new();
static MSG_RAM_CAP: OnceLock<usize> = OnceLock::new();

// ==================== 配置读取 ====================

fn config_value(base_dir: &Path, section: &str, key: &str) -> Option<String> {
    let path = base_dir.join("config.toml");
    let raw = std::fs::read_to_string(path).ok()?;
    let doc: toml::Value = toml::from_str(&raw).ok()?;
    let t = doc.get(section).and_then(|v| v.as_table())?;
    match t.get(key) {
        Some(toml::Value::String(s)) => Some(s.clone()),
        Some(toml::Value::Boolean(b)) => Some(b.to_string()),
        Some(toml::Value::Integer(i)) => Some(i.to_string()),
        _ => None,
    }
}

pub fn log_store_path(base_dir: &Path) -> Option<PathBuf> {
    config_value(base_dir, "log", "store").filter(|s| !s.is_empty()).map(|s| resolve(base_dir, &s))
}

/// message.ram_store：缺省=true(100)；true→100；false→0(关)；数字→条数
pub fn ram_cap(base_dir: &Path) -> usize {
    *MSG_RAM_CAP.get_or_init(|| match config_value(base_dir, "message", "ram_store") {
        None => RAM_DEFAULT,
        Some(v) if v == "true" => RAM_DEFAULT,
        Some(v) if v == "false" => 0,
        Some(v) => v.parse::<usize>().unwrap_or(RAM_DEFAULT).min(RAM_CAP_MAX),
    })
}

pub fn msg_store_path(base_dir: &Path) -> Option<PathBuf> {
    config_value(base_dir, "message", "store").filter(|s| !s.is_empty()).map(|s| resolve(base_dir, &s))
}

fn resolve(base_dir: &Path, p: &str) -> PathBuf {
    let pb = PathBuf::from(p);
    if pb.is_absolute() { pb } else { base_dir.join(pb) }
}

pub static LOG_RING: std::sync::OnceLock<tokio::sync::Mutex<std::collections::VecDeque<serde_json::Value>>> = std::sync::OnceLock::new();
const LOG_MEM_LIMIT: usize = 2000;
pub fn recent_logs() -> &'static tokio::sync::Mutex<std::collections::VecDeque<serde_json::Value>> {
    LOG_RING.get_or_init(|| tokio::sync::Mutex::new(std::collections::VecDeque::with_capacity(LOG_MEM_LIMIT)))
}
pub fn push_framework_log(base_dir: &std::path::Path, entry: serde_json::Value) {
    let _ = append_log(base_dir, &entry);
    let ring = recent_logs();
    if let Ok(mut g) = ring.try_lock() {
        if g.len() >= LOG_MEM_LIMIT { g.pop_front(); }
        g.push_back(entry);
    }
}
fn msg_ram() -> &'static Mutex<VecDeque<MsgStoreRecord>> {
    MSG_RAM.get_or_init(|| Mutex::new(VecDeque::with_capacity(RAM_DEFAULT)))
}

/// 插件启动初期初始化（读配置、预分配内存环）
pub fn init(base_dir: &Path) {
    let cap = ram_cap(base_dir);
    let ring = msg_ram();
    if cap == 0 { ring.lock().unwrap().clear(); }
    else { ring.lock().unwrap().reserve(cap.min(RAM_DEFAULT)); }
}

// ==================== 追加写（NDJSON，分卷） ====================

struct Appender { path: PathBuf }

fn open_append(stem: &Path) -> std::io::Result<Appender> {
    if let Some(parent) = stem.parent() { std::fs::create_dir_all(parent)?; }
    // 找当前最新的卷，未超限就继续追加，超限切新卷
    let mut cur = stem.with_extension("ndjson");
    if let Ok(meta) = std::fs::metadata(&cur) {
        if meta.len() >= VOL_BYTES {
            cur = next_vol(stem);
        }
    } else if let Some(v) = latest_vol(stem) {
        if std::fs::metadata(&v).map(|m| m.len() < VOL_BYTES).unwrap_or(false) { cur = v; }
        else { cur = next_vol(stem); }
    }
    Ok(Appender { path: cur })
}

impl Appender {
    fn write_line(&mut self, line: &str) -> std::io::Result<()> {
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(&self.path)?;
        f.write_all(line.as_bytes())?;
        f.write_all(b"\n")?;
        Ok(())
    }
}

fn latest_vol(stem: &Path) -> Option<PathBuf> {
    let dir = stem.parent()?;
    let base = stem.file_name()?.to_string_lossy().to_string();
    let mut entries = std::fs::read_dir(dir).ok()?.filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.file_name().and_then(|s| s.to_str()).map(|n| n.starts_with(&base) && n.ends_with(".ndjson")).unwrap_or(false))
        .collect::<Vec<_>>();
    entries.sort();
    entries.pop()
}

fn next_vol(stem: &Path) -> PathBuf {
    let stamp = chrono::Local::now().format("%Y%m%d").to_string();
    let mut i = 1u32;
    loop {
        let p = stem.with_file_name(format!("{}.{}-{stamp:}.ndjson", stem.file_name().unwrap().to_string_lossy(), i));
        if !p.exists() { return p; }
        i += 1;
    }
}

fn append_line(stem: &Path, line: &str) {
    // 每次 append 后 fsync 由调用方（直通模式）或批量策略决定；这里只负责追加
    let mut a = match open_append(stem) { Ok(a) => a, Err(e) => { tracing::warn!("追加 {} 失败: {e}", stem.display()); return; } };
    if let Err(e) = a.write_line(line) { tracing::warn!("写入 {} 失败: {e}", a.path.display()); }
}

fn stem_of(store: &Path) -> PathBuf {
    // store 形如 xxx/xxx.json → 卷文件 xxx.json.20261220-001.ndjson（保留用户给的名字做词干）
    store.with_extension("")
}

// ==================== message 记录 ====================

/// 收到消息：进内存环 + （开了 store）追加落盘
pub fn record_receive(base_dir: &Path, msg: super::abi::InMessage) {
    let rec = MsgStoreRecord::Receive(msg);
    push_ram(rec.clone());
    if let Some(p) = msg_store_path(base_dir) { append_line(&stem_of(&p), &serde_json::to_string(&rec).unwrap_or_default()); }
}

/// 发出消息：进内存环 + （开了 store）追加落盘
pub fn record_send(base_dir: &Path, umo: String, message: Vec<super::abi::OutComponent>, message_id: Option<String>, ts: Option<i64>) {
    let rec = MsgStoreRecord::Send(super::abi::SendRecord { umo, message, message_id, timestamp: ts.or_else(|| Some(now_ms())) });
    push_ram(rec.clone());
    if let Some(p) = msg_store_path(base_dir) { append_line(&stem_of(&p), &serde_json::to_string(&rec).unwrap_or_default()); }
}

/// 直通模式（ram_store=false）：只落盘，不在内存留
pub fn record_send_passthrough(base_dir: &Path, umo: String, message: Vec<super::abi::OutComponent>, message_id: Option<String>) {
    let rec = MsgStoreRecord::Send(super::abi::SendRecord { umo, message, message_id, timestamp: Some(now_ms()) });
    if let Some(p) = msg_store_path(base_dir) { append_line(&stem_of(&p), &serde_json::to_string(&rec).unwrap_or_default()); }
}

fn push_ram(rec: MsgStoreRecord) {
    let cap = MSG_RAM_CAP.get().copied().unwrap_or(RAM_DEFAULT);
    if cap == 0 { return; }
    let mut ring = msg_ram().lock().unwrap();
    ring.push_back(rec);
    while ring.len() > cap { ring.pop_front(); }
}

// ==================== log 落盘 ====================

/// log 落盘（开了 log.store 才写）。存**原始 ${var:xxx}**，vars 原样带在条目里。
pub fn append_log(base_dir: &Path, entry: &Value) {
    let Some(p) = log_store_path(base_dir) else { return; };
    let mut line = entry.clone();
    // 归一：确保有 ts 字段便于归并排序
    if line.get("timestamp").is_none() && line.get("ts").is_none() {
        if let Some(obj) = line.as_object_mut() { obj.insert("ts".into(), Value::from(now_ms())); }
    }
    append_line(&stem_of(&p), &serde_json::to_string(&line).unwrap_or_default());
}

pub fn now_ms() -> i64 { chrono::Utc::now().timestamp_millis() }

// ==================== 查询（磁盘 + 内存归并） ====================

/// 读磁盘卷（新→旧），逐行过滤；limit 满足即停。跳过损坏的尾行。
fn scan_ndjson(stem: &Path, cond: &QueryCond, mut f: impl FnMut(Value) -> bool) {
    let dir = stem.parent().unwrap_or(Path::new("."));
    let base = stem.file_name().unwrap_or_default().to_string_lossy().to_string();
    let mut files: Vec<PathBuf> = match std::fs::read_dir(dir) {
        Ok(rd) => rd.filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.file_name().and_then(|s| s.to_str()).map(|n| n.starts_with(&base) && n.ends_with(".ndjson")).unwrap_or(false))
            .collect(),
        Err(_) => return,
    };
    files.sort_by(|a, b| b.cmp(a)); // 新卷先读
    let re = cond.regex.as_ref().and_then(|r| regex::Regex::new(r).ok());
    let limit = cond.limit.unwrap_or(usize::MAX);
    let mut got = 0usize;
    for path in files {
        if got >= limit { break; }
        let Ok(mut file) = std::fs::File::open(&path) else { continue; };
        // 倒序读行：新消息先命中（limit 截断时拿到的是最新的）
        let mut buf = String::new();
        let _ = file.read_to_string(&mut buf);
        let mut lines: Vec<&str> = buf.lines().filter(|l| !l.trim().is_empty()).collect();
        lines.reverse();
        for l in lines {
            let Ok(mut v) = serde_json::from_str::<Value>(l) else { continue; };
            // 信封 {type,data}：message 查询展开 data 到顶层便于匹配，但保留 type
            if let Some(obj) = v.as_object_mut() {
                if let Some(data) = obj.get("data").cloned() {
                    if let Some(dobj) = data.as_object() {
                        for (k, val) in dobj { obj.entry(k.clone()).or_insert(val.clone()); }
                    }
                }
            }
            if match_cond(&v, cond, &re) {
                got += 1;
                if !f(v) { return; }
                if got >= limit { return; }
            }
        }
    }
}

pub fn query_log(base_dir: &Path, cond: &QueryCond) -> anyhow::Result<String> {
    let mut out: Vec<Value> = Vec::new();
    // 磁盘
    if let Some(p) = log_store_path(base_dir) {
        let stem = stem_of(&p);
        let limit = cond.limit.unwrap_or(usize::MAX);
        scan_ndjson(&stem, cond, |v| { out.push(v); out.len() < limit });
    }
    // 内存：框架 log 环（plugin.rs 维护，{level,target,timestamp,message,...}）
    if out.len() < cond.limit.unwrap_or(usize::MAX) {
        let re = cond.regex.as_ref().and_then(|r| regex::Regex::new(r).ok());
        {
            let mut guard = recent_logs().lock().await;
            for e in guard.iter().rev() {
                if match_cond(e, cond, &re) { out.push(e.clone()); if out.len() >= cond.limit.unwrap_or(usize::MAX) { break; } }
            }
        }
    }
    // 按时间稳定排序（旧→新）
    out.sort_by_key(|v| ts_of(v));
    out.dedup_by(|a, b| ts_of(a) == ts_of(b) && a.get("message") == b.get("message") && a.get("data") == b.get("data"));
    Ok(serde_json::to_string(&out).unwrap_or_else(|_| "[]".into()))
}

pub fn query_message(base_dir: &Path, cond: &QueryCond) -> anyhow::Result<String> {
    let limit = cond.limit.unwrap_or(usize::MAX);
    let mut out: Vec<Value> = Vec::new();
    if let Some(p) = msg_store_path(base_dir) {
        scan_ndjson(&stem_of(&p), cond, |v| { out.push(v); out.len() < limit });
    }
    // 内存环
    if out.len() < limit {
        let re = cond.regex.as_ref().and_then(|r| regex::Regex::new(r).ok());
        let ring = msg_ram().lock().unwrap();
        for rec in ring.iter().rev() {
            let mut v = serde_json::to_value(rec).unwrap_or(Value::Null);
            if let Some(obj) = v.as_object_mut() {
                if let Some(data) = obj.get("data").cloned() {
                    if let Some(dobj) = data.as_object() { for (k, val) in dobj { obj.entry(k.clone()).or_insert(val.clone()); } }
                }
            }
            if match_cond(&v, cond, &re) { out.push(v); if out.len() >= limit { break; } }
        }
    }
    out.sort_by_key(|v| ts_of(v));
    Ok(serde_json::to_string(&out).unwrap_or_else(|_| "[]".into()))
}

fn ts_of(v: &Value) -> i64 {
    for k in ["timestamp", "ts", "time"] {
        if let Some(t) = v.get(k).and_then(|x| x.as_i64()) { return t; }
        if let Some(s) = v.get(k).and_then(|x| x.as_str()) { if let Ok(t) = s.parse::<f64>() { return t as i64; } }
    }
    0
}

fn match_cond(v: &Value, c: &QueryCond, re: &Option<regex::Regex>) -> bool {
    if let Some(d) = c.direction.as_ref() {
        let t = v.get("type").and_then(|x| x.as_str()).unwrap_or("receive");
        let t = if t.eq_ignore_ascii_case("send") { "send" } else { "receive" };
        if d != "all" && d != t { return false; }
    }
    if let Some(u) = c.umo.as_ref() { if v.get("umo").and_then(|x| x.as_str()).map(|s| s != u).unwrap_or(true) { return false; } }
    if let Some(s) = c.sender.as_ref() {
        let hit = v.get("sender").and_then(|s| s.get("user_id")).and_then(|x| x.as_str())
            .or_else(|| v.get("sender").and_then(|s| s.get("nickname")).and_then(|x| x.as_str()))
            .map(|x| x.contains(s)).unwrap_or(false);
        if !hit { return false; }
    }
    if let Some(l) = c.level.as_ref() {
        if v.get("level").and_then(|x| x.as_str()).map(|x| x.to_ascii_lowercase() != l.to_ascii_lowercase()).unwrap_or(true) { return false; }
    }
    if let Some(t) = c.target.as_ref() {
        if v.get("target").and_then(|x| x.as_str()).map(|x| x != t).unwrap_or(true) { return false; }
    }
    let t = ts_of(v);
    if let Some(f) = c.time_from { if t < f { return false; } }
    if let Some(t2) = c.time_to { if t > t2 { return false; } }
    if let Some(k) = c.keyword.as_ref() {
        let hay = serde_json::to_string(v).unwrap_or_default();
        if !hay.contains(k) { return false; }
    }
    if let Some(re) = re.as_ref() {
        let hay = serde_json::to_string(v).unwrap_or_default();
        if !re.is_match(&hay) { return false; }
    }
    true
}

/// log 缓冲查询条件里 before（msg_id）暂不支持按 id 跳；message 的 before 按 message_id 过滤
pub fn apply_before(cond: &mut QueryCond) {
    // 预留：调用方可把 before 转成 time_from 等；目前不处理
    let _ = cond;
}

/// 供 Seek 引入（分卷大文件未来可倒序 seek 读，保留 import）
#[allow(dead_code)]
 fn _seek_usage(f: &mut std::fs::File) -> std::io::Result<u64> { f.seek(SeekFrom::End(0)) }
