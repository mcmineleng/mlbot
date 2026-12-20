//! mlbot 构建脚本：i18n 编码 + 构建信息生成。
//!
//! 配置读自 Cargo.toml 的 [package.metadata.mlbot.i18n]（配置法，与同族项目一致）：
//!   inputs                         输入目录（相对项目根，默认 i18n）
//!   outputs                        输出目录（相对项目根，默认 i18n_outputs）
//!   fallback_list                  兜底语言列表
//!   [.static] all                  true=非内置语言也静态嵌入(include_bytes!)（默认 false）
//!   [.static] fallback             all=false 时，是否把 fallback_list 里的语言静态嵌入
//!   [.static.locale.<LOCALE>]      all=false 时，单独指定某语言静态/动态
//!
//! 编码用 qx-locale（domain 固定 "mlbot"）：
//!   - 扫描 <inputs>/*.toml 一起喂给 encode_locale_file。
//!   - C/POSIX 不产 .locale，由 render_builtin_rs 生成 match 源码 -> OUT_DIR/qx_builtin.rs，
//!     i18n.rs include! 进来当内置表（不读磁盘）。
//!   - 其余语言（en_US/zh_CN…）产出 .locale 到 <outputs>/<locale>/mlbot.locale（部署用）。
//!   - 被判为 static 的非内置语言，额外在 generated_locales.rs 里生成 include_bytes! 分支。
//!
//! 同时生成 OUT_DIR/generated_locales.rs：供 main.rs --version / --build-info 使用的
//! 构建信息常量（rustc / git / 时间），以及 FALLBACK_LIST / STATIC / DYNAMIC 语言清单。
//!
//! 注意：encode_locale_bin/encode_locale_file 落盘目录名经 normalize_strict 转小写，
//! 故路径里统一用小写 locale 名（C→c、zh_CN→zh_cn）。

use std::collections::HashMap;
use std::env;
use std::path::{Path, PathBuf};

const DOMAIN: &str = "mlbot";
const DEFAULT_INPUTS: &str = "i18n";
const DEFAULT_OUTPUTS: &str = "i18n_outputs";

fn main() {
    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let root = manifest_dir
        .parent()
        .expect("daemon/ 应有父目录（项目根）")
        .to_path_buf();
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR"));

    // 重跑触发条件
    println!("cargo:rerun-if-changed=build.rs");
    println!(
        "cargo:rerun-if-changed={}",
        manifest_dir.join("Cargo.toml").display()
    );
    println!("cargo:rerun-if-changed=.git/HEAD");

    let cfg = read_config(&manifest_dir);

    let inputs_dir = root.join(&cfg.inputs);
    let outputs_dir = root.join(&cfg.outputs);
    println!("cargo:rerun-if-changed={}", inputs_dir.display());

    std::fs::create_dir_all(&outputs_dir)
        .unwrap_or_else(|e| panic!("创建输出目录失败 {}: {e}", outputs_dir.display()));

    // 收集 <inputs>/*.toml 作为编码源（多文件：C/en_US/zh_CN/alias …）
    let mut sources: Vec<PathBuf> = Vec::new();
    match std::fs::read_dir(&inputs_dir) {
        Ok(rd) => {
            for ent in rd.flatten() {
                let p = ent.path();
                if p.extension().and_then(|s| s.to_str()) == Some("toml") {
                    println!("cargo:rerun-if-changed={}", p.display());
                    sources.push(p);
                }
            }
        }
        Err(e) => panic!("读取输入目录失败 {}: {e}", inputs_dir.display()),
    }
    sources.sort();
    if sources.is_empty() {
        panic!("{} 下没有 *.toml 翻译源", inputs_dir.display());
    }

    let src_strs: Vec<&str> = sources
        .iter()
        .map(|p| p.to_str().unwrap_or_else(|| panic!("路径非 UTF-8: {}", p.display())))
        .collect();

    // 编码：C/POSIX -> builtin；其余 -> .locale 落盘
    let res = qx_locale::encode_locale_file(
        &src_strs,
        outputs_dir.to_str().expect("输出路径非 UTF-8"),
        DOMAIN,
    )
    .expect("qx-locale 编码 i18n 失败（重复 key / 别名环 / ${locale} 环会在这里报 Err）");

    for p in &res.written_files {
        println!("written locale: {p}");
    }

    // 内置 C/POSIX 表 -> match 源码，静态嵌入。
    // qx-locale 生成源码首行带 inner attribute（#![allow(clippy::all)]），
    // i18n.rs 用 include!() 嵌进 mod 内部，inner attribute 在那种上下文非法，逐行剥掉。
    let builtin_rs: String = qx_locale::render_builtin_rs(&res.builtin, "qx_builtin")
        .lines()
        .filter(|l| !l.trim_start().starts_with("#!["))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(out_dir.join("qx_builtin.rs"), builtin_rs).expect("写 qx_builtin.rs 失败");
    println!("builtin C/POSIX keys: {}", res.builtin.len());

    // 落盘的实体语言（去掉内置 C/POSIX）：从 written_files 的目录名反推
    let mut disk_locales: Vec<String> = res
        .written_files
        .iter()
        .filter_map(|f| {
            Path::new(f)
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|s| s.to_str())
                .map(|s| s.to_ascii_lowercase())
        })
        .collect();
    disk_locales.sort();
    disk_locales.dedup();

    // 依据配置划分 static / dynamic（C/POSIX 恒为内置表，不参与此划分）
    let mut static_locales: Vec<String> = Vec::new();
    let mut dynamic_locales: Vec<String> = Vec::new();
    for loc in &disk_locales {
        if is_builtin(loc) {
            continue;
        }
        if decide_static(loc, &cfg) {
            static_locales.push(loc.clone());
        } else {
            dynamic_locales.push(loc.clone());
        }
    }
    static_locales.sort();
    dynamic_locales.sort();

    eprintln!("[build.rs] disk locales: {disk_locales:?}");
    eprintln!("[build.rs] static: {static_locales:?}");
    eprintln!("[build.rs] dynamic: {dynamic_locales:?}");

    // 生成 generated_locales.rs（语言清单 + static_bytes + 构建信息）
    let gen = generate_locales_rs(&cfg, &static_locales, &dynamic_locales, &outputs_dir);
    std::fs::write(out_dir.join("generated_locales.rs"), gen)
        .unwrap_or_else(|e| panic!("写入 generated_locales.rs 失败: {e}"));

    println!("cargo:rustc-env=QX_I18N_OUTPUTS={}", cfg.outputs);
}

// ---------------------------------------------------------------- config

#[derive(Debug)]
struct Config {
    inputs: String,
    outputs: String,
    /// [package.metadata.mlbot.i18n.static]
    static_: StaticCfg,
    fallback_list: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            inputs: DEFAULT_INPUTS.to_string(),
            outputs: DEFAULT_OUTPUTS.to_string(),
            static_: StaticCfg::default(),
            fallback_list: Vec::new(),
        }
    }
}

#[derive(Debug)]
struct StaticCfg {
    all: bool,
    fallback: bool,
    locale: HashMap<String, bool>,
}

impl Default for StaticCfg {
    fn default() -> Self {
        Self {
            all: false,
            fallback: false,
            locale: HashMap::new(),
        }
    }
}

/// 从 Cargo.toml 的 [package.metadata.mlbot.i18n] 读配置；缺失则给默认。
/// 手解析 toml::Value，不引 serde derive，避免 build-dependencies 多挂 serde。
fn read_config(manifest_dir: &Path) -> Config {
    let mut cfg = Config::default();
    let text = match std::fs::read_to_string(manifest_dir.join("Cargo.toml")) {
        Ok(t) => t,
        Err(_) => return cfg,
    };
    let val: toml::Value = match text.parse() {
        Ok(v) => v,
        Err(_) => return cfg,
    };
    let i18n = match val
        .get("package")
        .and_then(|p| p.get("metadata"))
        .and_then(|m| m.get("mlbot"))
        .and_then(|b| b.get("i18n"))
    {
        Some(i) => i,
        None => return cfg,
    };

    if let Some(s) = i18n.get("inputs").and_then(|v| v.as_str()) {
        cfg.inputs = s.to_string();
    }
    if let Some(s) = i18n.get("outputs").and_then(|v| v.as_str()) {
        cfg.outputs = s.to_string();
    }
    if let Some(arr) = i18n.get("fallback_list").and_then(|v| v.as_array()) {
        cfg.fallback_list = arr
            .iter()
            .filter_map(|x| x.as_str().map(|s| s.to_string()))
            .collect();
    }
    if let Some(st) = i18n.get("static") {
        if let Some(b) = st.get("all").and_then(|v| v.as_bool()) {
            cfg.static_.all = b;
        }
        if let Some(b) = st.get("fallback").and_then(|v| v.as_bool()) {
            cfg.static_.fallback = b;
        }
        if let Some(tbl) = st.get("locale").and_then(|v| v.as_table()) {
            for (k, v) in tbl {
                if let Some(b) = v.as_bool() {
                    cfg.static_.locale.insert(k.clone(), b);
                }
            }
        }
    }
    cfg
}

fn is_builtin(locale: &str) -> bool {
    let l = locale.to_ascii_lowercase();
    l == "c" || l == "posix"
}

fn decide_static(locale: &str, cfg: &Config) -> bool {
    if cfg.static_.all {
        return true;
    }
    if let Some((_, b)) = cfg
        .static_
        .locale
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(locale))
    {
        return *b;
    }
    if cfg.static_.fallback
        && cfg
            .fallback_list
            .iter()
            .any(|f| f.eq_ignore_ascii_case(locale))
    {
        return true;
    }
    false
}

// ---------------------------------------------------------------- codegen

fn generate_locales_rs(
    cfg: &Config,
    static_locales: &[String],
    dynamic_locales: &[String],
    outputs_dir: &Path,
) -> String {
    let mut s = String::new();
    s.push_str("// @generated by build.rs — do not edit\n\n");

    s.push_str(&format!(
        "pub const STATIC_ALL: bool = {};\n",
        cfg.static_.all
    ));
    s.push_str(&format!(
        "pub const STATIC_FALLBACK: bool = {};\n\n",
        cfg.static_.fallback
    ));

    s.push_str("pub const FALLBACK_LIST: &[&str] = &[");
    for (i, l) in cfg.fallback_list.iter().enumerate() {
        if i > 0 {
            s.push_str(", ");
        }
        s.push_str(&format!("{l:?}"));
    }
    s.push_str("];\n\n");

    s.push_str("pub static STATIC_LOCALES: &[(&str, &str)] = &[\n");
    for loc in static_locales {
        let lc = loc.to_ascii_lowercase();
        let abs = outputs_dir.join(&lc).join(format!("{DOMAIN}.locale"));
        let abs = abs.to_str().expect("非 UTF-8 路径");
        s.push_str(&format!("    ({loc:?}, {abs:?}),\n"));
    }
    s.push_str("];\n\n");

    s.push_str("pub static DYNAMIC_LOCALES: &[&str] = &[");
    for (i, l) in dynamic_locales.iter().enumerate() {
        if i > 0 {
            s.push_str(", ");
        }
        s.push_str(&format!("{l:?}"));
    }
    s.push_str("];\n\n");

    // 静态语言（非内置）走 include_bytes! 嵌入；内置 C/POSIX 走 qx_builtin，不在此列。
    s.push_str("pub fn static_bytes(name: &str) -> Option<&'static [u8]> {\n");
    s.push_str("    match name {\n");
    for loc in static_locales {
        let lc = loc.to_ascii_lowercase();
        let abs = outputs_dir.join(&lc).join(format!("{DOMAIN}.locale"));
        let abs = abs.to_str().expect("非 UTF-8 路径");
        s.push_str(&format!(
            "        {:?} => Some(include_bytes!({:?})),\n",
            lc, abs
        ));
    }
    s.push_str("        _ => None,\n");
    s.push_str("    }\n");
    s.push_str("}\n");

    s.push_str(&generate_build_info_rs(&manifest_dir_of(outputs_dir)));
    s
}

/// generated_locales.rs 的构建信息段需要项目根（manifest_dir）；
/// outputs_dir 是 <root>/i18n_outputs，取其父即 root。稳妥起见由调用方传入 root 更好，
/// 这里做兼容回退：拿不到就用当前目录。
fn manifest_dir_of(outputs_dir: &Path) -> PathBuf {
    outputs_dir
        .parent()
        .and_then(|p| p.parent())
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."))
}

// ---------------------------------------------------------------- build info

/// 生成构建信息常量段，追加到 generated_locales.rs 末尾。
/// 供 main.rs 的 --version / --build-info 使用：
///   BUILD_RUSTC_VERSION / BUILD_RUSTC_COMMIT / BUILD_RUSTC_BUILT_TIME
///   BUILD_TARGET / BUILD_TIME / BUILD_COMMIT / BUILD_DIRTY
fn generate_build_info_rs(manifest_dir: &Path) -> String {
    let (rustc_version, rustc_commit, rustc_built_time) = detect_rustc_parts();
    let target = env::var("TARGET").unwrap_or_else(|_| "unknown".to_string());
    let built_time = now_iso8601();
    let (commit, dirty) = detect_git(manifest_dir);

    let mut s = String::new();
    s.push_str("\n// ---- build info (generated by build.rs) ----\n");
    s.push_str(&format!(
        "pub const BUILD_RUSTC_VERSION: &str = {:?};\n",
        rustc_version
    ));
    s.push_str(&format!(
        "pub const BUILD_RUSTC_COMMIT: &str = {:?};\n",
        rustc_commit
    ));
    s.push_str(&format!(
        "pub const BUILD_RUSTC_BUILT_TIME: &str = {:?};\n",
        rustc_built_time
    ));
    s.push_str(&format!("pub const BUILD_TARGET: &str = {:?};\n", target));
    s.push_str(&format!("pub const BUILD_TIME: &str = {:?};\n", built_time));
    s.push_str(&format!("pub const BUILD_COMMIT: &str = {:?};\n", commit));
    s.push_str(&format!("pub const BUILD_DIRTY: bool = {};\n", dirty));
    s
}

fn detect_rustc_parts() -> (String, String, String) {
    let rustc = env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    match std::process::Command::new(&rustc).arg("--version").output() {
        Ok(out) if out.status.success() => {
            let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if s.is_empty() {
                ("unknown".into(), "unknown".into(), "unknown".into())
            } else {
                parse_rustc_version(&s)
            }
        }
        _ => ("unknown".into(), "unknown".into(), "unknown".into()),
    }
}

fn parse_rustc_version(full: &str) -> (String, String, String) {
    let s = full.trim();
    let body = s.strip_prefix("rustc ").unwrap_or(s);
    let version = body.split(" (").next().unwrap_or(body).trim().to_string();
    let version = if version.is_empty() { "unknown".into() } else { version };

    let (commit, built_time) = if let Some(start) = s.find('(') {
        let inner = s[start + 1..].trim().trim_end_matches(')').trim();
        let mut parts = inner.split_whitespace();
        (
            parts.next().unwrap_or("unknown").to_string(),
            parts.next().unwrap_or("unknown").to_string(),
        )
    } else {
        ("unknown".into(), "unknown".into())
    };

    (
        version,
        if commit.is_empty() { "unknown".into() } else { commit },
        if built_time.is_empty() { "unknown".into() } else { built_time },
    )
}

fn detect_git(manifest_dir: &Path) -> (String, bool) {
    let in_repo = std::process::Command::new("git")
        .args(["rev-parse", "--is-inside-work-tree"])
        .current_dir(manifest_dir)
        .output();
    match in_repo {
        Ok(out) if out.status.success() && String::from_utf8_lossy(&out.stdout).trim() == "true" => {
        }
        _ => return ("unknown".into(), false),
    }

    let commit = std::process::Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .current_dir(manifest_dir)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into());

    let dirty = std::process::Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(manifest_dir)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| !String::from_utf8_lossy(&o.stdout).trim().is_empty())
        .unwrap_or(false);

    (commit, dirty)
}

fn now_iso8601() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => format_unix_utc(d.as_secs()),
        Err(_) => "unknown".into(),
    }
}

fn format_unix_utc(secs: u64) -> String {
    let days = secs / 86400;
    let rem = secs % 86400;
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;

    let mut y: i64 = 1970;
    let mut d = days as i64;
    loop {
        let len = if is_leap(y) { 366 } else { 365 };
        if d < len {
            break;
        }
        d -= len;
        y += 1;
    }
    let month_lens: [i64; 12] = if is_leap(y) {
        [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    } else {
        [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    };
    let mut mo = 0usize;
    let mut day = d;
    for (i, &ml) in month_lens.iter().enumerate() {
        if day < ml {
            mo = i;
            break;
        }
        day -= ml;
    }
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y,
        mo + 1,
        day + 1,
        hh,
        mm,
        ss
    )
}

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}
