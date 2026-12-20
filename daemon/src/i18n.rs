//! 运行时多语言：启动时**只加载当前语言**的全部 mp，首次缺 key 才惰性加载 en_US 全套，
//! 命中后缓存一小时再释放，避免常驻内存。
//!
//! ## mp 布局
//! 每个语言一个文件（`<配置目录>/i18n/<lang>.mp`、`<插件目录>/i18n/<lang>.mp`），
//! 内容是 MessagePack 的 `map<string,string>`：key -> 文本。
//! 之所以只允许单文件，就是启动时能一次性把对应语言的所有 mp 读进内存，
//! 不用的语言一个字节都不加载。
//!
//! ## 命名空间
//! - 框架 mp 的 key 自动加 `mlbot.` 前缀，例如源文件 `"log.level.info"` -> `mlbot.log.level.info`。
//! - 插件 mp 的 key 自动加 `plugin.<id>.` 前缀，例如插件 i18n 里 `abc.cba` -> `plugin.<id>.abc.cba`。
//! - 插件文本里的占位符不带 `global:` 就落在自己命名空间 `plugin.<当前插件id>.<code>`；
//!   带 `global:` 则按完整 key 直取，可调框架（`mlbot.xxx`）或其它插件（`plugin.<id>.xxx`）。
//! - 例外：框架语言源里的 `punct.*` 是给框架/插件拼句子用的公共标点集合（全角/半角），
//!   加载时除了正式的 `mlbot.punct.*`，还会额外注册一份**不带前缀的同名 key**，
//!   因此 `${global:punct.comma}` 可直接命中，`${global:mlbot.punct.comma}` 同样有效。
//!
//! ## 占位替换
//! 插件的 `msg` / `target_msg` 可以在运行时动态拼串，用 `${key}` 引用翻译文本：
//! `"${qq.code_text}"` -> `QQ 号`，`"${qq.code_txt}: 123456789"` -> `QQ 号: 123456789`，
//! `"${global:mlbot.log.level.info}"` 可跨命名空间取框架文本。
//! 当前语言与 en_US 都查不到时原样保留 `${key}`，不静默吞掉内容。
//!
//! ## fallback
//! 当前语言查不到 key -> 用**编译期内嵌的 en_US 语言包**兜底（不依赖磁盘上是否部署了 i18n/），
//! 并用磁盘上的 en_US 覆盖/补充（框架自定义文本 + 各插件文本），缓存一小时后再按需重读磁盘。
//! 这样即使配置目录里一个语言文件都没有，框架日志也能显示英文。
//! 当前语言本身就是 en_US 时同样走这条兜底（磁盘 en_US 缺失也不影响内嵌部分）。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// 缺 key 时回退的语言。
pub const FALLBACK_LANG: &str = "en_US";
/// en_US 惰性缓存的存活时间（只影响磁盘部分；内嵌部分常驻）。
pub const FALLBACK_TTL: Duration = Duration::from_secs(3600);
pub const FRAMEWORK_PREFIX: &str = "mlbot.";
pub const PLUGIN_PREFIX: &str = "plugin.";
/// 插件 code 上声明「使用完整 key」的前缀。
pub const GLOBAL_PREFIX: &str = "global:";
/// 框架的公共标点集合：这些 key 额外注册一份不带 `mlbot.` 前缀的别名，
/// 便于 `${global:punct.xxx}` 直接拼句子。
pub const PUNCT_ALIAS_PREFIX: &str = "punct.";

/// 启动期扫出来的插件：id 决定命名空间，dir 决定去哪找 i18n/。
#[derive(Clone)]
struct PluginDir {
    id: String,
    dir: PathBuf,
}

struct State {
    config_dir: PathBuf,
    plugins: Vec<PluginDir>,
    /// 当前语言：框架 + 所有插件的 key 合并（都已带命名空间前缀）。
    current: HashMap<String, String>,
    /// en_US 惰性缓存；None 表示尚未加载或已过期释放。
    fallback: Option<(HashMap<String, String>, Instant)>,
}

static STATE: OnceLock<Mutex<State>> = OnceLock::new();

/// 构建期内嵌的 en_US 语言包（框架部分）。
/// `daemon/build.rs` 先把 `i18n/*.toml` 编码成 `OUT_DIR/i18n/en_US.mp`，这里再编进二进制，
/// 保证运行期没有任何语言文件时也有英文兜底。
static EMBEDDED_EN_US: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/i18n/en_US.mp"));

/// 内嵌 en_US 解析一次后常驻（没有 TTL，不读盘）。
static EMBEDDED_EN_US_MAP: OnceLock<HashMap<String, String>> = OnceLock::new();

fn embedded_en_us() -> &'static HashMap<String, String> {
    EMBEDDED_EN_US_MAP.get_or_init(|| rmp_serde::from_slice(EMBEDDED_EN_US).unwrap_or_default())
}

/// 启动时初始化（SIGHUP / ctl reload 时可再次调用以切换语言）。
/// 只加载当前语言；语言不是 en_US 时**不加载** en_US。
pub fn init(config_dir: &Path, plugins_dir: &Path, lang: &str) {
    let plugins = scan_plugin_dirs(plugins_dir);
    let state = State {
        config_dir: config_dir.to_path_buf(),
        plugins: plugins.clone(),
        current: load_lang(config_dir, &plugins, lang),
        fallback: None,
    };
    match STATE.get() {
        Some(lock) => *lock.lock().unwrap_or_else(|e| e.into_inner()) = state,
        None => {
            let _ = STATE.set(Mutex::new(state));
        }
    }
}

/// 按插件 id 解析 code 并取文本。
/// - `abc.cba` -> `plugin.<plugin_id>.abc.cba`
/// - `global:mlbot.log.level.info` / `global:plugin.<id>.xxx` -> 去掉前缀后直接查
/// 当前语言未命中则走 en_US 惰性 fallback。
pub fn lookup(plugin_id: &str, code: &str) -> Option<String> {
    let key = resolve_key(plugin_id, code);
    lookup_full_key(&key)
}

/// 框架自身用：直接按完整 key 查（同样享受 en_US fallback）。
pub fn lookup_global(full_key: &str) -> Option<String> {
    lookup_full_key(full_key)
}

/// 展开文本里的 `${key}` 占位符（按 plugin_id 的命名空间解析，同样享受 en_US fallback）。
/// 单趟扫描、不做递归：翻译文本里再出现 `${...}` 不会二次展开，避免循环。
/// 支持带 fallback 的语法：`${code["fallback text"]}`。如果当前语言有 `code`，返回翻译文本；
/// 如果没有，返回 `"fallback text"`（框架会按当前语言替换 `${fallback text}`，找不到就显示原文本）。
/// 缺 key / 语法不完整的占位符一律原样保留，便于发现拼写错误。
pub fn expand(plugin_id: &str, text: &str) -> String {
    if !text.contains("${") {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            // 没有闭合括号：剩余部分原样保留
            out.push_str(&rest[start..]);
            return out;
        };
        
        let placeholder = &after[..end];
        let (code, fallback) = if let Some((code, fb)) = placeholder.split_once("[").and_then(|(c, rest)| {
            rest.strip_suffix("]").map(|stripped| (c, stripped))
        }) {
            (code, Some(fb))
        } else {
            (placeholder, None)
        };
        
        let literal = &rest[start..start + 2 + end + 1];
        match if code.is_empty() { None } else { lookup(plugin_id, code) } {
            Some(v) => out.push_str(&v),
            None => {
                if let Some(fb) = fallback {
                    // 有 fallback：返回带引号的 fallback 文本，让框架按当前语言替换
                    out.push_str(&format!("${{{fb}}}", fb = fb));
                } else {
                    // 无 fallback：原样保留占位符
                    out.push_str(literal);
                }
            }
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

fn lookup_full_key(key: &str) -> Option<String> {
    let lock = STATE.get()?;
    let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(v) = st.current.get(key) {
        return Some(v.clone());
    }
    // 当前语言（包括 en_US 本身）缺 key 时都走兜底：
    // 内嵌 en_US 保证框架文本永远有英文，磁盘 en_US 再补充插件文本与自定义覆盖。
    ensure_fallback(&mut st);
    st.fallback.as_ref()?.0.get(key).cloned()
}

/// 首次 fallback 时合成 en_US：以内嵌语言包为底，再用磁盘上的 en_US 覆盖/补充。
/// 超过 TTL 释放后下次重新合成（会重新读盘，内嵌部分不重复解析）。
fn ensure_fallback(st: &mut State) {
    let expired = st
        .fallback
        .as_ref()
        .map(|(_, t)| t.elapsed() >= FALLBACK_TTL)
        .unwrap_or(false);
    if expired {
        st.fallback = None;
    }
    if st.fallback.is_none() {
        let mut map = embedded_en_us().clone();
        merge_lang(&mut map, &st.config_dir, &st.plugins, FALLBACK_LANG);
        st.fallback = Some((map, Instant::now()));
    }
}

/// 把 code 解析成带命名空间的完整 key。
fn resolve_key(plugin_id: &str, code: &str) -> String {
    if let Some(full) = code.strip_prefix(GLOBAL_PREFIX) {
        full.to_string()
    } else {
        format!("{PLUGIN_PREFIX}{plugin_id}.{code}")
    }
}

/// 加载某一语言的全部 mp：框架一份 + 每个插件一份，合并成一张带命名空间的 map。
/// 文件缺失/损坏一律视为「该语言没有这部分文本」，不阻断启动。
fn load_lang(config_dir: &Path, plugins: &[PluginDir], lang: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    merge_lang(&mut out, config_dir, plugins, lang);
    out
}

/// 把某一语言的框架 + 各插件 mp 合并进已有的 map（同名 key 覆盖旧值）。
fn merge_lang(
    out: &mut HashMap<String, String>,
    config_dir: &Path,
    plugins: &[PluginDir],
    lang: &str,
) {
    let file = format!("{lang}.mp");
    merge_mp(out, &config_dir.join("i18n").join(&file), FRAMEWORK_PREFIX);
    for p in plugins {
        let prefix = format!("{PLUGIN_PREFIX}{}.", p.id);
        merge_mp(out, &p.dir.join("i18n").join(&file), &prefix);
    }
}

/// 读一份 mp 并按前缀注入命名空间；key 已带同名前缀时不重复添加。
/// 框架 mp 里的 `punct.*` 额外写一份无前缀别名（见 [`PUNCT_ALIAS_PREFIX`]），
/// 让 `${global:punct.comma}` 这类拼句子占位符能直取。
fn merge_mp(out: &mut HashMap<String, String>, path: &Path, prefix: &str) {
    let Ok(bytes) = std::fs::read(path) else { return };
    let Ok(map) = rmp_serde::from_slice::<HashMap<String, String>>(&bytes) else {
        return;
    };
    for (k, v) in map {
        let short = k.strip_prefix(prefix).unwrap_or(&k).to_string();
        if prefix == FRAMEWORK_PREFIX && short.starts_with(PUNCT_ALIAS_PREFIX) {
            out.insert(short.clone(), v.clone());
        }
        let key = if k.starts_with(prefix) {
            k
        } else {
            format!("{prefix}{short}")
        };
        out.insert(key, v);
    }
}

/// 扫描插件目录，取 manifest 的 [info].id 作为命名空间 id（失败回退目录名）。
/// 只扫一次，之后 fallback 加载 en_US 时复用，不必重复读盘。
fn scan_plugin_dirs(plugins_dir: &Path) -> Vec<PluginDir> {
    let Ok(rd) = std::fs::read_dir(plugins_dir) else {
        return Vec::new();
    };
    let mut v: Vec<PluginDir> = rd
        .filter_map(|e| e.ok())
        .filter(|e| e.path().is_dir())
        .map(|e| {
            let dir = e.path();
            let id = crate::config::Manifest::load(&dir)
                .map(|m| m.info.id)
                .unwrap_or_else(|_| e.file_name().to_string_lossy().to_string());
            PluginDir { id, dir }
        })
        .collect();
    v.sort_by(|a, b| a.id.cmp(&b.id));
    v
}
