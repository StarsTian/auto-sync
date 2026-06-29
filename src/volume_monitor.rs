// 卷监控：列出可用卷、监听挂载事件

#[cfg(not(target_os = "macos"))]
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};

/// 卷信息
#[derive(Debug, Clone)]
pub struct VolumeInfo {
    /// 卷名
    pub name: String,
    /// 卷挂载路径
    pub path: PathBuf,
    /// 是否为可移动介质提示
    pub is_removable_hint: bool,
}

/// 列出当前所有可用卷
pub fn list_volumes() -> Vec<VolumeInfo> {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        list_volumes_unix()
    }
    #[cfg(windows)]
    {
        list_volumes_windows()
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        Vec::new()
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn list_volumes_unix() -> Vec<VolumeInfo> {
    // macOS 列出 /Volumes，Linux 列出 /media
    let base = if cfg!(target_os = "macos") {
        PathBuf::from("/Volumes")
    } else {
        PathBuf::from("/media")
    };

    let mut volumes = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&base) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                let name = entry.file_name().to_string_lossy().to_string();
                volumes.push(VolumeInfo {
                    name,
                    path,
                    is_removable_hint: false,
                });
            }
        }
    }
    volumes
}

#[cfg(windows)]
fn list_volumes_windows() -> Vec<VolumeInfo> {
    use windows::Win32::Storage::FileSystem::GetLogicalDrives;

    let mut volumes = Vec::new();
    unsafe {
        let mask = GetLogicalDrives();
        for i in 0..26u32 {
            if (mask & (1 << i)) != 0 {
                let letter = (b'A' + i as u8) as char;
                let name = format!("{}:", letter);
                let path = PathBuf::from(format!("{}:\\", letter));
                volumes.push(VolumeInfo {
                    name,
                    path,
                    is_removable_hint: false,
                });
            }
        }
    }
    volumes
}

/// 卷挂载监听器
pub struct VolumeWatcher {
    stop_flag: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl VolumeWatcher {
    /// 启动监听。`on_mount` 在检测到新卷挂载时被调用，参数为卷名。
    ///
    /// macOS 使用 notify 监听 `/Volumes` 的 create 事件；其他平台回退到 2 秒轮询。
    pub fn start<F>(on_mount: F) -> Result<Self>
    where
        F: Fn(String) + Send + 'static,
    {
        let stop_flag = Arc::new(AtomicBool::new(false));
        let stop_for_thread = stop_flag.clone();

        #[cfg(target_os = "macos")]
        let handle = start_macos_watcher(stop_for_thread, on_mount)?;

        #[cfg(not(target_os = "macos"))]
        let handle = start_polling_watcher(stop_for_thread, on_mount);

        Ok(Self {
            stop_flag,
            handle: Some(handle),
        })
    }

    /// 停止监听
    pub fn stop(&self) {
        self.stop_flag.store(true, Ordering::SeqCst);
    }
}

impl Drop for VolumeWatcher {
    fn drop(&mut self) {
        self.stop();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// macOS 平台：用 notify 监听 /Volumes 的 create 事件
#[cfg(target_os = "macos")]
fn start_macos_watcher<F>(
    stop_flag: Arc<AtomicBool>,
    on_mount: F,
) -> Result<thread::JoinHandle<()>>
where
    F: Fn(String) + Send + 'static,
{
    use notify::{Config, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
    use std::sync::mpsc;

    let (tx, rx) = mpsc::channel::<notify::Result<notify::Event>>();
    let mut watcher = RecommendedWatcher::new(
        move |res| {
            let _ = tx.send(res);
        },
        Config::default().with_poll_interval(Duration::from_secs(1)),
    )?;
    watcher.watch(
        PathBuf::from("/Volumes").as_path(),
        RecursiveMode::NonRecursive,
    )?;

    let handle = thread::spawn(move || {
        // 持有 watcher 防止其被 drop
        let _watcher = watcher;
        // 简单去抖：记录最近处理的 (卷名, 时间)
        let mut last: Option<(String, std::time::Instant)> = None;
        while !stop_flag.load(Ordering::SeqCst) {
            match rx.recv_timeout(Duration::from_millis(500)) {
                Ok(Ok(event)) => {
                    if let EventKind::Create(_) = event.kind {
                        for path in &event.paths {
                            if let Some(name) = path.file_name() {
                                let name = name.to_string_lossy().to_string();
                                // 1 秒内同名卷不重复处理
                                let now = std::time::Instant::now();
                                let dup = last
                                    .as_ref()
                                    .map(|(n, t)| {
                                        n == &name && now.duration_since(*t) < Duration::from_secs(1)
                                    })
                                    .unwrap_or(false);
                                if dup {
                                    continue;
                                }
                                last = Some((name.clone(), now));
                                on_mount(name);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    });

    Ok(handle)
}

/// 非 macOS 平台：轮询 list_volumes，对比新增卷
#[cfg(not(target_os = "macos"))]
fn start_polling_watcher<F>(
    stop_flag: Arc<AtomicBool>,
    on_mount: F,
) -> thread::JoinHandle<()>
where
    F: Fn(String) + Send + 'static,
{
    thread::spawn(move || {
        let mut known: HashSet<String> = list_volumes().into_iter().map(|v| v.name).collect();
        while !stop_flag.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_secs(2));
            let current: HashSet<String> = list_volumes().into_iter().map(|v| v.name).collect();
            for name in current.difference(&known) {
                on_mount(name.clone());
            }
            known = current;
        }
    })
}

/// 阻塞式监听卷挂载，用于 CLI watch 子命令。Ctrl-C 时优雅退出。
pub fn watch_volumes_blocking<F>(on_mount: F) -> Result<()>
where
    F: Fn(String) + Send + 'static,
{
    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_for_handler = stop_flag.clone();

    // 设置 Ctrl-C 处理：置位停止标志
    ctrlc::set_handler(move || {
        stop_for_handler.store(true, Ordering::SeqCst);
    })
    .context("设置 Ctrl-C 处理失败")?;

    #[cfg(target_os = "macos")]
    {
        let stop_clone = stop_flag.clone();
        // 启动监听线程（线程随 stop_flag 退出而被分离并在下次循环退出）
        let _handle = start_macos_watcher(stop_clone, on_mount)?;
        // 主线程等待退出信号
        while !stop_flag.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(200));
        }
    }

    #[cfg(not(target_os = "macos"))]
    {
        let handle = start_polling_watcher(stop_flag.clone(), on_mount);
        // 主线程等待退出信号
        while !stop_flag.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(200));
        }
        // 停止轮询线程并等待退出
        stop_flag.store(true, Ordering::SeqCst);
        let _ = handle.join();
    }

    Ok(())
}
