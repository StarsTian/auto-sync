// 自更新模块：检查 GitHub Releases 并下载安装包

use serde::Deserialize;
use std::io::Write;
use std::path::{Path, PathBuf};

const REPO_API_URL: &str = "https://api.github.com/repos/AutoSync/AutoSync/releases/latest";

/// GitHub Release 的精简响应结构
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub struct ReleaseInfo {
    pub tag_name: String,
    pub name: String,
    pub html_url: String,
    pub body: Option<String>,
    pub prerelease: bool,
    pub published_at: Option<String>,
    pub assets: Vec<ReleaseAsset>,
}

#[derive(Debug, Deserialize)]
pub struct ReleaseAsset {
    pub name: String,
    pub browser_download_url: String,
    pub size: u64,
}

/// 版本比较结果
#[derive(Debug, Clone)]
pub enum UpdateStatus {
    /// 当前已是最新版本
    UpToDate,
    /// 有新版本可用
    NewVersion {
        tag: String,
        url: String,
        changelog: String,
        download_asset: Option<DownloadAsset>,
    },
}

/// 可下载的安装包信息
#[derive(Debug, Clone)]
pub struct DownloadAsset {
    pub url: String,
    pub filename: String,
    pub size: u64,
}

/// 下载进度消息
#[derive(Debug, Clone)]
pub enum DownloadProgress {
    /// 下载中：已下载字节 / 总字节
    Downloading { downloaded: u64, total: u64 },
    /// 下载完成：文件路径
    Completed(PathBuf),
    /// 下载失败
    Failed(String),
}

/// 解析 semver 版本号为数字元组（忽略 pre-release 后缀用于比较）
fn parse_version(v: &str) -> Option<(u64, u64, u64)> {
    let v = v.trim_start_matches('v');
    let main_part = v.split('-').next()?;
    let parts: Vec<&str> = main_part.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    Some((
        parts[0].parse().ok()?,
        parts[1].parse().ok()?,
        parts[2].parse().ok()?,
    ))
}

/// 比较两个版本号，返回 true 表示 new_ver > current_ver
fn is_newer(current: &str, new_ver: &str) -> bool {
    let cur = parse_version(current);
    let new = parse_version(new_ver);
    match (cur, new) {
        (Some(c), Some(n)) => n > c,
        _ => false,
    }
}

/// 根据当前平台选择匹配的安装包
fn pick_platform_asset(assets: &[ReleaseAsset]) -> Option<DownloadAsset> {
    let (suffix, alt_suffix) = if cfg!(target_os = "macos") {
        if cfg!(target_arch = "aarch64") {
            ("macos-arm64.dmg", "macos-arm64.DMG")
        } else {
            ("macos-x86_64.dmg", "macos-x86_64.DMG")
        }
    } else if cfg!(target_os = "windows") {
        ("windows-x86_64.msi", "windows-x86_64.exe")
    } else {
        return None;
    };

    // 优先匹配 MSI（Windows），其次匹配 DMG/EXE
    for asset in assets {
        if asset.name.ends_with(suffix) || asset.name.ends_with(alt_suffix) {
            return Some(DownloadAsset {
                url: asset.browser_download_url.clone(),
                filename: asset.name.clone(),
                size: asset.size,
            });
        }
    }
    // Windows 次选：exe
    if cfg!(target_os = "windows") {
        for asset in assets {
            if asset.name.contains("windows") && asset.name.ends_with(".exe") {
                return Some(DownloadAsset {
                    url: asset.browser_download_url.clone(),
                    filename: asset.name.clone(),
                    size: asset.size,
                });
            }
        }
    }
    None
}

/// 通过 GitHub API 检查最新 Release
pub fn check_for_update(current_version: &str) -> Result<UpdateStatus, String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("创建 tokio runtime 失败: {e}"))?;

    rt.block_on(async {
        let client = reqwest::Client::builder()
            .user_agent("AutoSync-UpdateChecker")
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|e| format!("创建 HTTP 客户端失败: {e}"))?;

        let resp = client
            .get(REPO_API_URL)
            .send()
            .await
            .map_err(|e| format!("请求 GitHub API 失败: {e}"))?;

        if !resp.status().is_success() {
            return Err(format!("GitHub API 返回错误: {}", resp.status()));
        }

        let release: ReleaseInfo = resp
            .json()
            .await
            .map_err(|e| format!("解析 Release 信息失败: {e}"))?;

        if is_newer(current_version, &release.tag_name) {
            let download_asset = pick_platform_asset(&release.assets);
            Ok(UpdateStatus::NewVersion {
                tag: release.tag_name,
                url: release.html_url,
                changelog: release.body.unwrap_or_default(),
                download_asset,
            })
        } else {
            Ok(UpdateStatus::UpToDate)
        }
    })
}

/// 在后台线程检查更新，通过 channel 返回结果
pub fn spawn_update_check() -> crossbeam_channel::Receiver<Result<UpdateStatus, String>> {
    let (tx, rx) = crossbeam_channel::bounded(1);
    let current = env!("CARGO_PKG_VERSION").to_string();

    std::thread::spawn(move || {
        let result = check_for_update(&current);
        let _ = tx.send(result);
    });

    rx
}

/// 获取下载保存目录（~/Downloads/AutoSync/）
fn download_dir() -> Result<PathBuf, String> {
    let dir = dirs::download_dir()
        .or_else(dirs::home_dir)
        .ok_or_else(|| "无法确定下载目录".to_string())?;
    Ok(dir.join("AutoSync"))
}

/// 在后台线程下载安装包，通过 channel 报告进度
pub fn spawn_download(asset: DownloadAsset) -> crossbeam_channel::Receiver<DownloadProgress> {
    let (tx, rx) = crossbeam_channel::bounded(64);
    let total = asset.size;

    std::thread::spawn(move || {
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(e) => {
                let _ = tx.send(DownloadProgress::Failed(format!("创建 runtime 失败: {e}")));
                return;
            }
        };

        let result = rt.block_on(async {
            let client = reqwest::Client::builder()
                .user_agent("AutoSync-UpdateChecker")
                .timeout(std::time::Duration::from_secs(300))
                .build()
                .map_err(|e| format!("创建 HTTP 客户端失败: {e}"))?;

            let resp = client
                .get(&asset.url)
                .send()
                .await
                .map_err(|e| format!("下载请求失败: {e}"))?;

            if !resp.status().is_success() {
                return Err(format!("下载失败: HTTP {}", resp.status()));
            }

            let save_dir = download_dir()?;
            std::fs::create_dir_all(&save_dir)
                .map_err(|e| format!("创建下载目录失败: {e}"))?;
            let save_path = save_dir.join(&asset.filename);
            let tmp_path = save_path.with_extension("tmp");

            // 流式下载到临时文件
            let mut file = std::fs::File::create(&tmp_path)
                .map_err(|e| format!("创建临时文件失败: {e}"))?;

            let mut downloaded: u64 = 0;
            let mut stream = resp.bytes_stream();
            use futures_util::StreamExt;

            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|e| format!("读取数据失败: {e}"))?;
                file.write_all(&chunk)
                    .map_err(|e| format!("写入文件失败: {e}"))?;
                downloaded += chunk.len() as u64;
                let _ = tx.send(DownloadProgress::Downloading {
                    downloaded,
                    total: total.max(downloaded),
                });
            }

            file.flush().map_err(|e| format!("刷新文件失败: {e}"))?;
            drop(file);

            // 原子重命名
            std::fs::rename(&tmp_path, &save_path)
                .map_err(|e| format!("重命名文件失败: {e}"))?;

            Ok(save_path)
        });

        match result {
            Ok(path) => {
                let _ = tx.send(DownloadProgress::Completed(path));
            }
            Err(e) => {
                let _ = tx.send(DownloadProgress::Failed(e));
            }
        }
    });

    rx
}

/// 打开文件所在目录并选中文件（macOS Finder / Windows Explorer）
pub fn reveal_in_file_manager(path: &Path) -> Result<(), String> {
    let path_str = path.to_string_lossy().to_string();
    if cfg!(target_os = "macos") {
        std::process::Command::new("open")
            .arg("-R")
            .arg(path)
            .spawn()
            .map_err(|e| format!("打开 Finder 失败: {e}"))?;
    } else if cfg!(target_os = "windows") {
        std::process::Command::new("explorer")
            .arg(format!("/select,{}", path_str))
            .spawn()
            .map_err(|e| format!("打开资源管理器失败: {e}"))?;
    } else {
        // Linux: 打开所在目录
        if let Some(parent) = path.parent() {
            open::that(parent).map_err(|e| format!("打开目录失败: {e}"))?;
        }
    }
    Ok(())
}
