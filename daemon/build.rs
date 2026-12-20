//! 编译期 i18n 打包：把项目根的语言源文件合并成一份 toml，再按语言各自编码成 MessagePack。
//!
//! 源格式（项目根 `i18n/*.toml`，同时兼容 `i18/*.toml`）：
//! ```toml
//! [zh_CN]
//! "log.level.info" = "信息"
//! "boot.framework" = "框架启动"
//! ```
//! - 顶层每个表就是一个语言；**文件名不限制语言**，所以 `en_US.toml` 里写 `[zh_CN]`、或
//!   一个 `all.toml` 里写全部语言，都是合法的，构建时统一合并。
//! - key 必须带引号且至少含一个 `.`，否则 TOML 会把它解析成嵌套表而不是扁平 key。
//! - value 只能是字符串；词语和整句都可以。
//!
//! 产出（每个语言**单独一份** mp，便于运行时只加载当前语言那一份）：
//! - `$OUT_DIR/i18n/all.toml`：合并后的同一份 toml（便于检查合并结果）
//! - `$OUT_DIR/i18n/<lang>.mp` 与项目根 `outputs/i18n/<lang>.mp`：MessagePack 的
//!   `map<string, string>`，即 key -> 文本。
//!
//! 部署时把 `outputs/i18n/` 拷到配置目录的 `i18n/` 下即可；框架启动从那里读。

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::PathBuf;

fn main() {
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR 未设置"));
    let root = manifest
        .parent()
        .expect("CARGO_MANIFEST_DIR 没有父目录")
        .to_path_buf();
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR 未设置")).join("i18n");
    fs::create_dir_all(&out).expect("创建 OUT_DIR/i18n 失败");

    // 收集全部源 toml；目录名 i18n 为主，i18 作为兼容别名一并读取。
    // 排序保证合并结果稳定（同语言同 key 时按文件路径顺序，后者覆盖前者）。
    let mut sources: Vec<PathBuf> = Vec::new();
    for name in ["i18n", "i18"] {
        let dir = root.join(name);
        if !dir.is_dir() {
            continue;
        }
        println!("cargo:rerun-if-changed={}", dir.display());
        let mut files: Vec<PathBuf> = fs::read_dir(&dir)
            .unwrap_or_else(|e| panic!("读取 {} 失败: {e}", dir.display()))
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("toml"))
            .collect();
        files.sort();
        sources.extend(files);
    }

    // 合并：[语言] -> { key -> 文本 }
    let mut merged: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    for f in &sources {
        println!("cargo:rerun-if-changed={}", f.display());
        let raw = fs::read_to_string(f)
            .unwrap_or_else(|e| panic!("读取 {} 失败: {e}", f.display()));
        let doc: toml::Value = toml::from_str(&raw)
            .unwrap_or_else(|e| panic!("解析 {} 失败: {e}", f.display()));
        let top = doc
            .as_table()
            .unwrap_or_else(|| panic!("{} 顶层必须是表", f.display()));
        for (lang, val) in top {
            let table = val.as_table().unwrap_or_else(|| {
                panic!("{} 的 [{lang}] 必须是表（语言表内放 key = 文本）", f.display())
            });
            let bucket = merged.entry(lang.clone()).or_default();
            for (k, v) in table {
                assert!(
                    k.contains('.'),
                    "{} 的 [{lang}] 里 key {k:?} 必须至少含一个 '.'（并写成带引号的扁平 key）",
                    f.display()
                );
                let text = v.as_str().unwrap_or_else(|| {
                    panic!("{} 的 [{lang}] 里 {k:?} 的值必须是字符串", f.display())
                });
                bucket.insert(k.clone(), text.to_string());
            }
        }
    }

    // en_US 会被 daemon/src/i18n.rs 用 include_bytes! 编进二进制当兜底，
    // 必须先确保它存在，否则 rustc 报一个难以定位的「找不到文件」。
    assert!(
        merged.contains_key("en_US"),
        "缺少 [en_US] 语言源（i18n/*.toml），无法生成内嵌英文兜底 en_US.mp"
    );

    // 合并后的同一份 toml；key 一律带引号输出，避免被当成 dotted key 展开成表。
    let mut all = String::from("# 由 daemon/build.rs 合并生成，请勿手改\n\n");
    for (lang, kv) in &merged {
        all.push_str(&format!("[{lang}]\n"));
        for (k, v) in kv {
            all.push_str(&format!("{} = {}\n", toml_quote(k), toml_quote(v)));
        }
        all.push('\n');
    }
    fs::write(out.join("all.toml"), &all).expect("写 all.toml 失败");

    // 每个语言单独编码成一份 mp；同时同步一份到项目根 outputs/i18n/ 供部署拷贝。
    let dist = root.join("outputs").join("i18n");
    fs::create_dir_all(&dist).expect("创建 outputs/i18n 失败");
    fs::write(dist.join("all.toml"), &all).expect("写 outputs/i18n/all.toml 失败");
    for (lang, kv) in &merged {
        let bytes = rmp_serde::to_vec(kv).unwrap_or_else(|e| panic!("编码 [{lang}] 为 mp 失败: {e}"));
        let name = format!("{lang}.mp");
        fs::write(out.join(&name), &bytes).expect("写 OUT_DIR mp 失败");
        fs::write(dist.join(&name), &bytes).expect("写 outputs/i18n mp 失败");
    }
}

/// TOML basic string 字面量（带引号），转义反斜杠、引号与换行等。
fn toml_quote(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    o.push('"');
    for c in s.chars() {
        match c {
            '\\' => o.push_str("\\\\"),
            '"' => o.push_str("\\\""),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if c.is_control() => o.push_str(&format!("\\u{:04X}", c as u32)),
            c => o.push(c),
        }
    }
    o.push('"');
    o
}
