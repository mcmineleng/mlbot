//! 架构/系统标识：给插件 install 脚本注入 ARCH / SYSTEM / KERNEL 三个变量。
//!
//! 取值来源：`rustc -vV` 的 host 三元组（如 aarch64-unknown-linux-gnu），
//! 拿不到时退化到 std::env::consts。规则：
//!   ARCH   —— 三元组第一段，归一到 x86 / x86_64 / aarch64 / armv7 等；
//!   KERNEL —— 内核：linux / nt / darwin（android 归到 linux）；
//!   SYSTEM —— 运行环境/ABI：gnu / musl / windows / android / msvc。

/// 一次性探测结果，进程内不变。
#[derive(Debug, Clone)]
pub struct Target {
    pub arch: String,
    pub system: String,
    pub kernel: String,
}

impl Target {
    /// 现场探测：先取 rustc host 三元组，失败则空串（各字段再各自退化）。
    pub fn detect() -> Self {
        let host = std::process::Command::new("rustc")
            .arg("-vV")
            .output()
            .ok()
            .and_then(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .find_map(|l| l.strip_prefix("host:").map(|s| s.trim().to_string()))
            })
            .unwrap_or_default();
        let parts: Vec<&str> = host.split('-').collect();
        // host 形如 aarch64-unknown-linux-gnu / x86_64-pc-windows-msvc / armv7-linux-androideabi
        let arch = parts
            .first()
            .copied()
            .unwrap_or(std::env::consts::ARCH)
            .to_string();
        let arch = normalize_arch(&arch);

        // 三元组里找 kernel / abi 段
        let joined = host.to_lowercase();
        let kernel = if joined.contains("windows") {
            "nt"
        } else if joined.contains("darwin") || joined.contains("apple") {
            "darwin"
        } else if joined.contains("android") {
            "linux" // android 内核即 linux
        } else if joined.contains("linux") {
            "linux"
        } else {
            match std::env::consts::OS {
                "windows" => "nt",
                "macos" => "darwin",
                other => other,
            }
        }
        .to_string();

        let system = if joined.contains("musl") {
            "musl"
        } else if joined.contains("android") {
            "android"
        } else if joined.contains("windows")
            || joined.contains("msvc")
            || joined.contains("gnu") == false && std::env::consts::OS == "windows"
        {
            "windows"
        } else if joined.contains("gnu") {
            "gnu"
        } else if joined.contains("msvc") {
            "msvc"
        } else {
            match std::env::consts::OS {
                "windows" => "windows",
                _ => "gnu",
            }
        }
        .to_string();

        Self {
            arch,
            system,
            kernel,
        }
    }
}

fn normalize_arch(s: &str) -> String {
    match s {
        "amd64" => "x86_64",
        "arm64" => "aarch64",
        "i386" | "i686" => "x86",
        _ => s,
    }
    .to_string()
}
