//! 插件安装：`mlbot install <package.zip> [--into <dir>]`
//!
//! 流程：
//!   1. 把 zip 解压到临时目录（PLUGIN_TEMP_DIR）；
//!   2. 读取 manifest（根目录或 general/ 下的 manifest.toml），取出元信息；
//!   3. 注入环境变量：PLUGIN_TEMP_DIR / PLUGIN_ID / PLUGIN_NAME / PLUGIN_AUTHOR /
//!      PLUGIN_DESC / PLUGIN_DESCFILE / PLUGIN_START_CMD / PLUGIN_STOP_CMD /
//!      PLUGIN_RESTART_CMD / PLUGIN_RELOAD_CMD / ARCH / SYSTEM / KERNEL；
//!   4. 若临时目录内有 install.sh（Unix）/ install.cmd（Windows），赋权并执行；
//!      脚本负责把插件「真正安装」到目标位置；
//!   5. 没有安装脚本时，把整个临时目录原样移动为 <plugins_dir>/<id>（即直接安装）。

use crate::arch;
use crate::config::Manifest;
use crate::log;

use std::path::{Path, PathBuf};

/// install 子命令参数。
pub struct InstallOpts {
    pub zip: PathBuf,
    pub into: Option<PathBuf>,
}

/// 执行安装。返回最终安装目录（成功时）。
pub async fn run(opts: InstallOpts, plugins_dir: &Path) -> anyhow::Result<PathBuf> {
    let target = arch::Target::detect();

    // 1. 解压到临时目录
    let tmp = std::env::temp_dir().join(format!("mlbot-install-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp)?;
    extract_zip(&opts.zip, &tmp)?;
    log::emit(log::Ev::PluginInstallExtracted {
        zip: opts.zip.display().to_string(),
        tmp: tmp.display().to_string(),
    });

    // 2. 定位 manifest
    let manifest_path = locate_manifest(&tmp)
        .ok_or_else(|| anyhow::anyhow!("包内未找到 manifest.toml（根目录或 general/ 下）"))?;
    let manifest = Manifest::load(&manifest_path)?;
    let info = &manifest.info;
    let run_tbl = manifest.run.clone().unwrap_or_default();

    // manifest 所在目录即插件内容根目录（manifest 在 general/ 下时取上级）
    let content_root = manifest_path
        .parent()
        .and_then(|p| (p.file_name().and_then(|s| s.to_str()) == Some("general")).then(|| p.parent().unwrap_or(p).to_path_buf()))
        .unwrap_or_else(|| manifest_path.parent().unwrap_or(&tmp).to_path_buf());

    // 3. 组装环境变量
    let mut envs: Vec<(String, String)> = vec![
        ("PLUGIN_TEMP_DIR".into(), tmp.display().to_string()),
        ("PLUGIN_ID".into(), info.id.clone()),
        ("PLUGIN_NAME".into(), info.name.clone().unwrap_or_default()),
        ("PLUGIN_AUTHOR".into(), info.author.clone().unwrap_or_default()),
        ("PLUGIN_DESC".into(), info.desc.clone().unwrap_or_default()),
        ("PLUGIN_DESCFILE".into(), info.descfile.clone().unwrap_or_default()),
        ("PLUGIN_START_CMD".into(), run_tbl.start.clone().unwrap_or_default()),
        ("PLUGIN_STOP_CMD".into(), run_tbl.stop.clone().unwrap_or_default()),
        ("PLUGIN_RESTART_CMD".into(), run_tbl.restart.clone().unwrap_or_default()),
        ("PLUGIN_RELOAD_CMD".into(), run_tbl.reload.clone().unwrap_or_default()),
        ("ARCH".into(), target.arch.clone()),
        ("SYSTEM".into(), target.system.clone()),
        ("KERNEL".into(), target.kernel.clone()),
    ];

    // 4. 有无安装脚本
    let install_dest = opts.into.unwrap_or_else(|| plugins_dir.join(&info.id));
    let (script, is_cmd) = pick_install_script(&content_root);
    if let Some(script_path) = script {
        #[cfg(unix)]
        if !is_cmd {
            use std::os::unix::fs::PermissionsExt;
            let mut perm = std::fs::metadata(&script_path)?.permissions();
            perm.set_mode(0o755);
            std::fs::set_permissions(&script_path, perm)?;
        }
        envs.push(("PLUGIN_INSTALL_DIR".into(), install_dest.display().to_string()));
        log::emit(log::Ev::PluginInstallScript {
            id: info.id.clone(),
            script: script_path.display().to_string(),
        });
        let status = run_script(&script_path, &content_root, &envs).await?;
        if !status.success() {
            anyhow::bail!("install 脚本退出码非 0：{:?}", status.code());
        }
        // 脚本自行负责安装；tmp 留给脚本/用户处置，这里不清理
        Ok(install_dest)
    } else {
        // 5. 无脚本：把内容根目录整个移动为安装目录
        std::fs::create_dir_all(&install_dest)?;
        copy_dir_all(&content_root, &install_dest)?;
        let _ = std::fs::remove_dir_all(&tmp);
        log::emit(log::Ev::PluginInstallDone {
            id: info.id.clone(),
            dir: install_dest.display().to_string(),
        });
        Ok(install_dest)
    }
}

/// 选安装脚本：Unix 优先 install.sh，Windows 优先 install.cmd。
/// 返回 (路径, 是否 cmd)。
fn pick_install_script(root: &Path) -> (Option<PathBuf>, bool) {
    #[cfg(unix)]
    {
        let sh = root.join("install.sh");
        if sh.exists() {
            return (Some(sh), false);
        }
    }
    let cmd = root.join("install.cmd");
    if cmd.exists() {
        return (Some(cmd), true);
    }
    #[cfg(not(unix))]
    {
        let sh = root.join("install.sh");
        if sh.exists() {
            return (Some(sh), false);
        }
    }
    (None, false)
}

async fn run_script(
    script: &Path,
    cwd: &Path,
    envs: &[(String, String)],
) -> anyhow::Result<std::process::ExitStatus> {
    #[cfg(windows)]
    let mut cmd = tokio::process::Command::new("cmd");
    #[cfg(windows)]
    cmd.arg("/C").arg(script);
    #[cfg(unix)]
    let mut cmd = tokio::process::Command::new("sh");
    #[cfg(unix)]
    cmd.arg(script);
    #[cfg(not(any(windows, unix)))]
    let mut cmd = tokio::process::Command::new(script);
    cmd.current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::inherit());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    Ok(cmd.status().await?)
}

fn extract_zip(zip: &Path, dest: &Path) -> anyhow::Result<()> {
    let file = std::fs::File::open(zip)?;
    let mut archive = zip::ZipArchive::new(file)
        .map_err(|e| anyhow::anyhow!("打开 zip 失败 {}: {}", zip.display(), e))?;
    for i in 0..archive.len() {
        let mut entry = archive.by_index(i)?;
        let name = entry.name().to_string();
        // 防目录穿越
        let outpath = sanitize_path(dest, &name)?;
        if entry.is_dir() {
            std::fs::create_dir_all(&outpath)?;
        } else {
            if let Some(parent) = outpath.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut out = std::fs::File::create(&outpath)?;
            std::io::copy(&mut entry, &mut out)?;
        }
        #[cfg(unix)]
        if let Some(mode) = entry.unix_mode() {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&outpath, std::fs::Permissions::from_mode(mode))?;
        }
    }
    Ok(())
}

fn sanitize_path(base: &Path, name: &str) -> anyhow::Result<PathBuf> {
    let p = PathBuf::from(name);
    let mut out = base.to_path_buf();
    for comp in p.components() {
        use std::path::Component;
        match comp {
            Component::Normal(c) => out.push(c),
            Component::CurDir => {}
            Component::ParentDir => anyhow::bail!("zip 内含非法路径：{name}"),
            _ => {}
        }
    }
    Ok(out)
}

fn locate_manifest(root: &Path) -> Option<PathBuf> {
    let cand = root.join("manifest.toml");
    if cand.exists() {
        return Some(cand);
    }
    let cand = root.join("general").join("manifest.toml");
    if cand.exists() {
        return Some(cand);
    }
    // 递归一层（包可能套了个顶层目录）
    if let Ok(rd) = std::fs::read_dir(root) {
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                let c = p.join("manifest.toml");
                if c.exists() {
                    return Some(c);
                }
                let c = p.join("general").join("manifest.toml");
                if c.exists() {
                    return Some(c);
                }
            }
        }
    }
    None
}

fn copy_dir_all(src: &Path, dst: &Path) -> anyhow::Result<()> {
    for e in std::fs::read_dir(src)? {
        let e = e?;
        let p = e.path();
        let dest = dst.join(e.file_name());
        if p.is_dir() {
            std::fs::create_dir_all(&dest)?;
            copy_dir_all(&p, &dest)?;
        } else {
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::copy(&p, &dest)?;
        }
    }
    Ok(())
}
