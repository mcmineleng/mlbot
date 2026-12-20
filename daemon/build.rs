//! 编译期 i18n：用 qx-locale 把项目根 `i18n/` 的 TOML 源编码成二进制。
//!
//! 源（i18n/）：
//!   - C.toml       -> [locale.C] / [locale.POSIX]  内置硬编码表（英文兜底，gettext C 语义）
//!   - en_US.toml   -> [locale.en_US]               动态语言（完整英文），编码成 .locale
//!   - zh_CN.toml   -> [locale.zh_CN]               动态语言，编码成 .locale
//!   - alias.toml   -> [alias] en = "en_US"         别名，编码期展开成实体拷贝
//!
//! domain 隔离：key 本身不带 domain，domain 在编码调用处指定。框架自己的翻译 domain = "mlbot"。
//! 插件用自己的 plugin_id 当 domain，由插件/宿主在运行期另编 .locale（不在此 build.rs 范围）。
//!
//! 产出：
//!   - 动态 .locale -> 项目根 i18n_outputs/<locale>/<domain>.locale（部署拷到配置目录 i18n/）
//!   - 内置 C 表    -> render_builtin_rs 生成 Rust match 源码，写到 OUT_DIR/qx_builtin.rs，
//!                     i18n.rs 里 include! 进去静态嵌入（不依赖磁盘）

use std::env;
use std::path::PathBuf;

fn main() {
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let root = manifest.parent().expect("无父目录").to_path_buf();
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR"));
    let i18n_src = root.join("i18n");

    println!("cargo:rerun-if-changed={}", i18n_src.display());
    for name in ["C.toml", "en_US.toml", "zh_CN.toml", "alias.toml"] {
        println!("cargo:rerun-if-changed={}", i18n_src.join(name).display());
    }

    // 动态语言（en_US、zh_CN）+ 别名（en->en_US）编码到 i18n_outputs，domain = mlbot。
    // C/POSIX 不产 .locale（内置），但 encode 会顺带在 builtin 里返回它们的表。
    let sources = [
        i18n_src.join("C.toml"),
        i18n_src.join("en_US.toml"),
        i18n_src.join("zh_CN.toml"),
        i18n_src.join("alias.toml"),
    ];
    let out_locales = root.join("i18n_outputs");
    std::fs::create_dir_all(&out_locales).expect("创建 i18n_outputs 失败");

    let src_strs: Vec<&str> = sources
        .iter()
        .map(|p| p.to_str().expect("路径非 UTF-8"))
        .collect();
    let res = qx_locale::encode_locale_file(
        &src_strs,
        out_locales.to_str().expect("路径非 UTF-8"),
        "mlbot", // domain：框架自己
    )
    .expect("qx-locale 编码 i18n 失败（重复 key / 别名环 / ${locale} 环会在这里报 Err）");

    for p in &res.written_files {
        println!("written locale: {p}");
    }

    // 内置 C/POSIX 表 -> 生成 match 源码，静态嵌入二进制。
    let builtin_rs = qx_locale::render_builtin_rs(&res.builtin, "qx_builtin");
    // qx-locale 生成的源码首行带 inner attribute（#![allow(clippy::all)]），
    // 但 i18n.rs 用 include!() 把它嵌进函数/模块内部，inner attribute 在那种上下文非法。
    // 这里逐行剥掉 inner attribute（#![...]），保留其余内容。
    let builtin_rs: String = builtin_rs
        .lines()
        .filter(|l| {
            let t = l.trim_start();
            !t.starts_with("#![")
        })
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(out_dir.join("qx_builtin.rs"), builtin_rs).expect("写 qx_builtin.rs 失败");

    println!("builtin C/POSIX keys: {}", res.builtin.len());
}
