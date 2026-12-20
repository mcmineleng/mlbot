//! 插件安装：`mlbot install <package.zip> [--into <dir>]`
//!
//! 流程：
//!   1. 把 zip 解压到临时目录（PLUGIN_TEMP_DIR）；
//!   2. 读取 manifest（根目录或 general/ 下的 manifest.toml），取出元信息；
//!   3. 注入环境变量：PLUGIN_TEMP_DIR / PLUGIN_ID / PLUGIN_NAME / PLUGIN_AUTHOR /
//!      PLUGIN_DESC / PLUGIN_DESCFILE / PLUGIN_START_CMD / PLUGIN_STOP_CMD /
//!      PLUGIN_RESTART_CMD / PLUGIN_RELOAD_CMD / ARCH / SYSTEM / KERNEL；
//!   4. 若 manifest 的 [install] 表配置了当前平台的安装脚本（sh / cmd），
//!      按配置路径定位脚本、赋权并执行（不写配置则不执行，不探测固定文件名）；
//!   5. 没有配置安装脚本时，把整个临时目录原样移动为 <plugins_dir>/<id>（即直接安装）。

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
    let manifest = Manifest::load_from_file(&manifest_path)?;
    let info = &manifest.info;
    let run_tbl = manifest.run.clone().unwrap_or_default();

    // manifest 所在目录即插件内容根目录（manifest 在 general/ 下时取上级）
    let content_root = manifest_path
        .parent()
        .and_then(|p| {
            (p.file_name().and_then(|s| s.to_str()) == Some("general"))
                .then(|| p.parent().unwrap_or(p).to_path_buf())
        })
        .unwrap_or_else(|| manifest_path.parent().unwrap_or(&tmp).to_path_buf());

    // 3. 组装环境变量
    let mut envs: Vec<(String, String)> = vec![
        ("PLUGIN_TEMP_DIR".into(), tmp.display().to_string()),
        ("PLUGIN_ID".into(), info.id.clone()),
        ("PLUGIN_NAME".into(), info.name.clone().unwrap_or_default()),
        (
            "PLUGIN_AUTHOR".into(),
            info.author.clone().unwrap_or_default(),
        ),
        ("PLUGIN_DESC".into(), info.desc.clone().unwrap_or_default()),
        (
            "PLUGIN_DESCFILE".into(),
            info.descfile.clone().unwrap_or_default(),
        ),
        (
            "PLUGIN_START_CMD".into(),
            run_tbl.start().unwrap_or_default(),
        ),
        ("PLUGIN_STOP_CMD".into(), run_tbl.stop().unwrap_or_default()),
        (
            "PLUGIN_RESTART_CMD".into(),
            run_tbl.restart().unwrap_or_default(),
        ),
        (
            "PLUGIN_RELOAD_CMD".into(),
            run_tbl.reload().unwrap_or_default(),
        ),
        ("ARCH".into(), target.arch.clone()),
        ("SYSTEM".into(), target.system.clone()),
        ("KERNEL".into(), target.kernel.clone()),
    ];

    // 4. 是否配置了安装脚本（仅认 manifest 的 [install]，不探测固定文件名）
    let install_dest = opts.into.unwrap_or_else(|| plugins_dir.join(&info.id));
    let (script, is_cmd) = pick_install_script(&content_root, manifest.install.as_ref())?;
    if let Some(script_path) = script {
        #[cfg(unix)]
        if !is_cmd {
            use std::os::unix::fs::PermissionsExt;
            let mut perm = std::fs::metadata(&script_path)?.permissions();
            perm.set_mode(0o755);
            std::fs::set_permissions(&script_path, perm)?;
        }
        envs.push((
            "PLUGIN_INSTALL_DIR".into(),
            install_dest.display().to_string(),
        ));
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

/// 选安装脚本：只读 manifest 的 [install] 表，按当前平台取对应字段。
/// Unix 取 sh，Windows 取 cmd；路径相对插件内容根目录。未配置则不执行，
/// 即使包内存在 install.sh / install.cmd 也不探测。返回 (路径, 是否 cmd)。
fn pick_install_script(
    root: &Path,
    install: Option<&crate::config::InstallTable>,
) -> anyhow::Result<(Option<PathBuf>, bool)> {
    let tbl = match install {
        Some(t) => t,
        None => return Ok((None, false)),
    };
    #[cfg(windows)]
    let (configured, is_cmd) = (tbl.cmd.as_deref(), true);
    #[cfg(not(windows))]
    let (configured, is_cmd) = (tbl.sh.as_deref(), false);

    let rel = match configured {
        Some(s) if !s.trim().is_empty() => s.trim(),
        _ => return Ok((None, false)),
    };
    // 防目录穿越：规范化后必须仍在内容根目录内
    let path = root.join(rel);
    let canon_root = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    let canon_path = path.canonicalize().unwrap_or_else(|_| path.clone());
    if !canon_path.starts_with(&canon_root) {
        anyhow::bail!("[install] 脚本路径越出插件目录：{}", rel);
    }
    if path.is_file() {
        Ok((Some(path), is_cmd))
    } else {
        anyhow::bail!("[install] 配置的脚本不存在：{}", path.display())
    }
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

pub(crate) fn locate_manifest(root: &Path) -> Option<PathBuf> {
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

// ---- 流式安装共用：脚本执行 + 原子切换（同步，供阻塞解包线程调用） ----

/// 流式解包完成后的落盘阶段。
/// - 有 [install] 脚本：同步执行脚本（脚本自行安装到 PLUGIN_INSTALL_DIR）；
/// - 无脚本：把 content_root 原子移动到目标目录。
/// progress 回调阶段：run_script / move_files，百分比为阶段内 0..=100。
pub(crate) fn finalize_install(
    content_root: &Path,
    plugins_dir: &Path,
    into: Option<PathBuf>,
    manifest: &Manifest,
    progress: &mut dyn FnMut(&str, u8),
) -> anyhow::Result<PathBuf> {
    let target = arch::Target::detect();
    let info = &manifest.info;
    let run_tbl = manifest.run.clone().unwrap_or_default();
    let install_dest = into.unwrap_or_else(|| plugins_dir.join(&info.id));
    let (script, is_cmd) = pick_install_script(content_root, manifest.install.as_ref())?;

    let mut envs: Vec<(String, String)> = vec![
        ("PLUGIN_TEMP_DIR".into(), content_root.display().to_string()),
        ("PLUGIN_ID".into(), info.id.clone()),
        ("PLUGIN_NAME".into(), info.name.clone().unwrap_or_default()),
        ("PLUGIN_AUTHOR".into(), info.author.clone().unwrap_or_default()),
        ("PLUGIN_DESC".into(), info.desc.clone().unwrap_or_default()),
        ("PLUGIN_DESCFILE".into(), info.descfile.clone().unwrap_or_default()),
        ("PLUGIN_START_CMD".into(), run_tbl.start().unwrap_or_default()),
        ("PLUGIN_STOP_CMD".into(), run_tbl.stop().unwrap_or_default()),
        ("PLUGIN_RESTART_CMD".into(), run_tbl.restart().unwrap_or_default()),
        ("PLUGIN_RELOAD_CMD".into(), run_tbl.reload().unwrap_or_default()),
        ("ARCH".into(), target.arch.clone()),
        ("SYSTEM".into(), target.system.clone()),
        ("KERNEL".into(), target.kernel.clone()),
    ];

    progress("run_script", 0);
    if let Some(script_path) = script {
        #[cfg(unix)]
        if !is_cmd {
            use std::os::unix::fs::PermissionsExt;
            let mut perm = std::fs::metadata(&script_path)?.permissions();
            perm.set_mode(0o755);
            std::fs::set_permissions(&script_path, perm)?;
        }
        envs.push((
            "PLUGIN_INSTALL_DIR".into(),
            install_dest.display().to_string(),
        ));
        let status = run_script_sync(&script_path, content_root, &envs)?;
        if !status.success() {
            anyhow::bail!("install 脚本退出码非 0：{:?}", status.code());
        }
        progress("run_script", 100);
        if !install_dest.exists() {
            anyhow::bail!("install 脚本成功退出，但未创建目标目录 {}", install_dest.display());
        }
        progress("move_files", 100);
        return Ok(install_dest);
    }

    progress("run_script", 100);
    atomic_move_dir(content_root, &install_dest, plugins_dir)?;
    progress("move_files", 100);
    Ok(install_dest)
}

/// 同步执行安装脚本（阻塞线程中不能 await）。stdout/stderr 丢弃，避免污染框架 --json 输出。
fn run_script_sync(
    script: &Path,
    cwd: &Path,
    envs: &[(String, String)],
) -> anyhow::Result<std::process::ExitStatus> {
    #[cfg(windows)]
    let mut cmd = std::process::Command::new("cmd");
    #[cfg(windows)]
    cmd.arg("/C").arg(script);
    #[cfg(unix)]
    let mut cmd = std::process::Command::new("sh");
    #[cfg(unix)]
    cmd.arg(script);
    #[cfg(not(any(windows, unix)))]
    let mut cmd = std::process::Command::new(script);
    cmd.current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    Ok(cmd.status()?)
}

/// 原子切换：src（staging/content）-> dest（正式目录）。
/// 目标已存在时先把旧目录移到 .staging/.old-* 备份；失败则回滚。
/// 跨文件系统 rename 失败时回退为复制（复制失败同样回滚）。
fn atomic_move_dir(src: &Path, dest: &Path, plugins_dir: &Path) -> anyhow::Result<()> {
    let backup = plugins_dir
        .join(".staging")
        .join(format!(".old-{}", uuid::Uuid::new_v4()));
    let had_old = dest.exists();
    if had_old {
        std::fs::rename(dest, &backup)?;
    }
    match std::fs::rename(src, dest) {
        Ok(()) => {
            if had_old {
                let _ = std::fs::remove_dir_all(&backup);
            }
            Ok(())
        }
        Err(rename_err) => {
            // 跨 FS / Windows 占用等：回退到复制。
            let copied = (|| -> anyhow::Result<()> {
                std::fs::create_dir_all(dest)?;
                copy_dir_all(src, dest)?;
                let _ = std::fs::remove_dir_all(src);
                Ok(())
            })();
            match copied {
                Ok(()) => {
                    if had_old {
                        let _ = std::fs::remove_dir_all(&backup);
                    }
                    Ok(())
                }
                Err(copy_err) => {
                    if had_old {
                        let _ = std::fs::rename(&backup, dest);
                    }
                    Err(anyhow::anyhow!(
                        "原子切换失败：rename={}, copy={}",
                        rename_err,
                        copy_err
                    ))
                }
            }
        }
    }
}
