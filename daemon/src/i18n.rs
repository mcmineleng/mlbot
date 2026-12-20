//! 运行期多语言（基于 qx-locale，domain 隔离）。
//!
//! domain 语义：
//!   - 框架自己的翻译 domain = "mlbot"（build.rs 编码时指定）。
//!   - 每个插件用自己的 plugin_id 当 domain（运行期插件可另编 .locale 并 load）。
//!   - qx-locale 的全局 set_* 影响整个进程（含主框架与其他插件的数据源）；
//!     线程局部用 thread_* 系列（各线程独立视图，互不影响）。
//!
//! 文本占位符（expand）：
//!   - ${domain:key} -> 查指定 domain 的 key（如 ${mlbot:log.level.info}）
//!   - ${key}        -> 不带 domain 时按“调用方插件自己的 domain”查
//!   - ${var:name}   -> 运行期变量，由调用方 vars 表提供（log 事件层处理，此处不展开 var）
//!
//! C/POSIX：走 render_builtin_rs 生成的内置表（include! 进来），不读磁盘。

use std::collections::HashMap;
use std::path::Path;
use std::sync::OnceLock;

use qx_locale::{get_text, set_domain, set_locale, set_locale_dir, set_fallback_order};

/// 框架自己的 domain。
pub const FRAMEWORK_DOMAIN: &str = "mlbot";
/// 内置兜底 locale（qx-locale 的 C，英文）。
pub const BUILTIN_LOCALE: &str = "C";

/// 内置 C/POSIX 表：build.rs 用 render_builtin_rs 生成 match 源码，include! 成模块。
mod qx_builtin {
    include!(concat!(env!("OUT_DIR"), "/qx_builtin.rs"));
}

static INIT: OnceLock<()> = OnceLock::new();

/// 启动初始化：设置语言目录（配置目录下 i18n/）、domain=mlbot、当前 locale。
/// lang 例："zh_CN" / "en" / "C" / "zh-CN.UTF-8"（后缀会被 qx-locale 保留并剥除查表）。
pub fn init(config_dir: &Path, _plugins_dir: &Path, lang: &str) {
    let dir = config_dir.join("i18n");
    let dirs = vec![dir.to_string_lossy().into_owned()];
    // 目录可能不存在（未部署 .locale），忽略错误；内置 C 表仍可用。
    let _ = set_locale_dir(&dirs);
    let _ = set_domain(FRAMEWORK_DOMAIN);
    // 回退链：当前 -> C（内置英文兜底）
    let _ = set_fallback_order(&["C".to_string()]);
    let _ = set_locale(lang);
    INIT.set(()).ok();
}

/// 插件命名空间查一条：domain = plugin_id，key = code。
pub fn lookup(plugin_id: &str, code: &str) -> Option<String> {
    get_text(code, Some(plugin_id), None, &HashMap::new()).ok()
}

/// 框架自身查一条：domain = mlbot。
pub fn lookup_global(full_key: &str) -> Option<String> {
    get_text(full_key, Some(FRAMEWORK_DOMAIN), None, &HashMap::new()).ok()
}

/// 展开文本里的占位符：
///   ${domain:key} -> 查指定 domain
///   ${key}        -> 查 default_domain（调用方插件自己的 domain）
///   ${var:name}   -> 原样保留（由 log/调用方的 vars 表负责展开，这里不动）
/// 查不到的 ${...} 原样保留，不静默吞。
pub fn expand(default_domain: &str, text: &str) -> String {
    expand_with(default_domain, text, &|_, _, _| None)
}

/// 带自定义解析器的展开（供需要注入额外变量的场景）。resolver(domain, key, raw) -> Option<String>。
pub fn expand_with(
    default_domain: &str,
    text: &str,
    resolver: &dyn Fn(&str, &str, &str) -> Option<String>,
) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            // 找闭合 }
            let start = i + 2;
            let mut j = start;
            while j < bytes.len() && bytes[j] != b'}' {
                j += 1;
            }
            if j < bytes.len() {
                let inner = &text[start..j];
                if let Some(rest) = inner.strip_prefix("var:") {
                    // ${var:name} 保留原样（调用方 vars 负责）
                    out.push_str("${var:");
                    out.push_str(rest);
                    out.push('}');
                } else {
                    let (domain, key) = match inner.find(':') {
                        Some(pos) => (&inner[..pos], &inner[pos + 1..]),
                        None => (default_domain, inner),
                    };
                    let val = resolver(domain, key, inner)
                        .or_else(|| get_text(key, Some(domain), None, &HashMap::new()).ok())
                        .or_else(|| builtin_lookup(key));
                    match val {
                        Some(s) => out.push_str(&s),
                        None => {
                            // 查不到：原样保留 ${...}
                            out.push_str("${");
                            out.push_str(inner);
                            out.push('}');
                        }
                    }
                }
                i = j + 1;
                continue;
            }
        }
        out.push(text.as_bytes()[i] as char);
        i += 1;
    }
    out
}

/// 查内置 C 表（编译期内嵌），磁盘无 .locale 时的最终兜底。
pub fn builtin_lookup(key: &str) -> Option<String> {
    qx_builtin::qx_builtin(key).map(|s| s.to_string())
}

/// 暴露 qx-locale 的规范化工具，供 wasm/其他模块复用。
pub fn canonical_locale(s: &str) -> Option<String> {
    qx_locale::canonical_locale(s).ok()
}

pub fn locale_match_key(s: &str) -> Option<String> {
    qx_locale::locale_match_key(s).ok()
}
