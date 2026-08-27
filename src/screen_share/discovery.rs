// mDNS 发现：注册/浏览投屏发送方
//
// 服务类型：_autosync-screen._tcp.local.
// TXT 记录：device_name, protocol_version, signal_port
//
// 发送方：注册本机服务（含信令端口）
// 接收方：浏览同网段投屏发送方
//
// 独立于文件传输的发现服务，使用新服务类型 + 独立通道，互不干扰。

use std::collections::HashMap;
use std::thread;
use std::time::{Duration, Instant};

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};

use super::error::{Result, ScreenShareError};

/// mDNS 服务类型（屏幕投屏）
pub const SCREEN_SERVICE_TYPE: &str = "_autosync-screen._tcp.local.";

/// 投屏协议版本
pub const SCREEN_PROTOCOL_VERSION: u32 = 1;

/// 发送方列表最大容量
const MAX_SENDERS: usize = 50;

/// 设备列表推送节流间隔
const PUSH_THROTTLE: Duration = Duration::from_millis(500);

/// 发现的投屏发送方
#[derive(Debug, Clone)]
pub struct ScreenSenderDevice {
    /// 设备名
    pub name: String,
    /// IP 地址
    pub address: String,
    /// 信令 TCP 端口
    pub signal_port: u16,
    /// 协议版本
    pub protocol_version: u32,
}

/// 发现句柄：主线程持有，drop 时停止发现
pub struct ScreenDiscoveryHandle {
    stop_tx: Option<std::sync::mpsc::Sender<()>>,
    handle: Option<thread::JoinHandle<()>>,
    /// mDNS 守护进程（drop 时注销服务）
    daemon: Option<ServiceDaemon>,
    /// 注册的实例全名（用于注销）
    instance_fullname: Option<String>,
}

impl ScreenDiscoveryHandle {
    /// 停止发现并等待线程退出
    pub fn stop(&mut self) {
        // 1. 先通知发现线程退出
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        // 2. 等待发现线程退出（线程退出后不再从 receiver 读取）
        //    必须在操作 daemon 之前 join，否则 daemon 的 unregister/stop 会触发
        //    内部向已关闭的 browse receiver 发送事件，产生 "sending on a closed channel" 错误
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        // 3. 注销本机注册的服务（此时发现线程已退出，不会读取 receiver）
        if let (Some(d), Some(fullname)) = (self.daemon.as_ref(), self.instance_fullname.as_ref())
        {
            let _ = d.unregister(fullname);
        }
        // 4. 关闭 daemon 守护线程（停止周期性 SearchStarted 等内部事件）
        //    ServiceDaemon 未实现 Drop，必须显式 shutdown 否则守护线程和事件循环不会退出
        if let Some(d) = self.daemon.take() {
            let _ = d.shutdown();
        }
    }
}

impl Drop for ScreenDiscoveryHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// 注册为投屏发送方（发送方模式）
///
/// `device_name`：设备名
/// `signal_port`：信令 TCP 端口
/// `update_tx`：设备列表更新推送（发送方也会发现自己，可忽略）
pub fn register_sender(
    device_name: &str,
    signal_port: u16,
    update_tx: crossbeam_channel::Sender<Vec<ScreenSenderDevice>>,
) -> Result<ScreenDiscoveryHandle> {
    let daemon = ServiceDaemon::new().map_err(|e| ScreenShareError::Mdns(e.to_string()))?;

    let mut txt: HashMap<String, String> = HashMap::new();
    txt.insert("device_name".to_string(), device_name.to_string());
    txt.insert(
        "protocol_version".to_string(),
        SCREEN_PROTOCOL_VERSION.to_string(),
    );
    txt.insert("signal_port".to_string(), signal_port.to_string());

    // 追加 4 位随机 hex 后缀，避免实例名重名冲突
    // （如 "My PC" 与 "My-PC" 经 sanitize 后均变为 "My-PC"，会导致 mDNS 注册冲突）
    let instance = format!(
        "{}-{:04x}",
        sanitize_instance_name(device_name),
        rand::random::<u16>()
    );
    let service_info = ServiceInfo::new(
        SCREEN_SERVICE_TYPE,
        &instance,
        "autosync-screen-host",
        "",
        signal_port,
        txt,
    )
    .map_err(|e| ScreenShareError::Mdns(e.to_string()))?
    .enable_addr_auto();

    daemon
        .register(service_info)
        .map_err(|e| ScreenShareError::Mdns(e.to_string()))?;

    let fullname = format!("{}.{}", instance, SCREEN_SERVICE_TYPE);

    // 同时浏览，以便感知其他发送方（可选）
    let receiver = daemon
        .browse(SCREEN_SERVICE_TYPE)
        .map_err(|e| ScreenShareError::Mdns(e.to_string()))?;

    let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();

    let handle = thread::Builder::new()
        .name("screen-mdns-sender".to_string())
        .spawn(move || {
            run_discovery_loop(receiver, update_tx, stop_rx);
        })
        .map_err(|e| ScreenShareError::Mdns(format!("启动发现线程失败: {e}")))?;

    Ok(ScreenDiscoveryHandle {
        stop_tx: Some(stop_tx),
        handle: Some(handle),
        daemon: Some(daemon),
        instance_fullname: Some(fullname),
    })
}

/// 浏览投屏发送方（接收方模式）
///
/// 只浏览不注册。`update_tx` 在设备列表变化时推送最新列表。
pub fn browse_senders(
    update_tx: crossbeam_channel::Sender<Vec<ScreenSenderDevice>>,
) -> Result<ScreenDiscoveryHandle> {
    let daemon = ServiceDaemon::new().map_err(|e| ScreenShareError::Mdns(e.to_string()))?;

    let receiver = daemon
        .browse(SCREEN_SERVICE_TYPE)
        .map_err(|e| ScreenShareError::Mdns(e.to_string()))?;

    let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();

    let handle = thread::Builder::new()
        .name("screen-mdns-browser".to_string())
        .spawn(move || {
            run_discovery_loop(receiver, update_tx, stop_rx);
        })
        .map_err(|e| ScreenShareError::Mdns(format!("启动浏览线程失败: {e}")))?;

    Ok(ScreenDiscoveryHandle {
        stop_tx: Some(stop_tx),
        handle: Some(handle),
        daemon: Some(daemon),
        instance_fullname: None,
    })
}

/// 发现线程主循环（发送方注册模式和接收方浏览模式共用）
fn run_discovery_loop(
    receiver: flume::Receiver<ServiceEvent>,
    update_tx: crossbeam_channel::Sender<Vec<ScreenSenderDevice>>,
    stop_rx: std::sync::mpsc::Receiver<()>,
) {
    let mut devices: HashMap<String, ScreenSenderDevice> = HashMap::new();
    let mut last_push = Instant::now() - PUSH_THROTTLE;
    let mut dirty = false;

    loop {
        if stop_rx.try_recv().is_ok() {
            break;
        }
        match receiver.recv_timeout(Duration::from_millis(200)) {
            Ok(event) => match event {
                ServiceEvent::ServiceResolved(info) => {
                    let fullname = info.get_fullname().to_string();
                    let raw_name = info
                        .get_property_val_str("device_name")
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| {
                            fullname
                                .split('.')
                                .next()
                                .unwrap_or("unknown")
                                .to_string()
                        });
                    // 对来自 mDNS TXT 的设备名做 sanitize：
                    // 1) 限制最大长度，防止超长名破坏 UI 布局
                    // 2) 过滤控制字符，防止换行/控制符注入 UI 文本（#5）
                    let name = sanitize_display_name(&raw_name);
                    let protocol_version = info
                        .get_property_val_str("protocol_version")
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    let signal_port = info
                        .get_property_val_str("signal_port")
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(info.get_port());
                    let address = info
                        .get_addresses()
                        .iter()
                        .find_map(|a| match a {
                            std::net::IpAddr::V4(v4) if !v4.is_loopback() => Some(v4.to_string()),
                            _ => None,
                        })
                        .or_else(|| {
                            info.get_addresses().iter().find_map(|a| match a {
                                std::net::IpAddr::V6(v6) if !v6.is_loopback() => Some(v6.to_string()),
                                _ => None,
                            })
                        })
                        .unwrap_or_default();
                    if address.is_empty() {
                        continue;
                    }
                    if devices.len() >= MAX_SENDERS && !devices.contains_key(&fullname) {
                        continue;
                    }
                    devices.insert(
                        fullname,
                        ScreenSenderDevice {
                            name,
                            address,
                            signal_port,
                            protocol_version,
                        },
                    );
                    dirty = true;
                }
                ServiceEvent::ServiceRemoved(_, fullname)
                    if devices.remove(&fullname).is_some() => {
                        dirty = true;
                    }
                _ => {}
            },
            Err(flume::RecvTimeoutError::Timeout) => {}
            Err(_) => break,
        }
        if dirty && last_push.elapsed() >= PUSH_THROTTLE {
            push_update(&update_tx, &devices);
            dirty = false;
            last_push = Instant::now();
        }
    }
}

fn push_update(
    tx: &crossbeam_channel::Sender<Vec<ScreenSenderDevice>>,
    devices: &HashMap<String, ScreenSenderDevice>,
) {
    let list: Vec<ScreenSenderDevice> = devices.values().cloned().collect();
    let _ = tx.try_send(list);
}

/// mDNS 实例名合法化：只允许字母数字与连字符
fn sanitize_instance_name(name: &str) -> String {
    let sanitized: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect();
    if sanitized.is_empty() {
        "AutoSync".to_string()
    } else {
        sanitized
    }
}

/// 设备显示名清理：用于展示给 UI 的 device_name（来自 mDNS TXT，不可信）。
///
/// 1. 过滤控制字符（含换行 \n、制表 \t 等所有 C0/C1 控制符），防止 UI 文本注入。
/// 2. 限制最大长度，防止超长名破坏布局。
/// 3. 空名回退为占位符。
pub fn sanitize_display_name(name: &str) -> String {
    const MAX_LEN: usize = 64;
    let cleaned: String = name
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_LEN)
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        "unknown".to_string()
    } else {
        trimmed.to_string()
    }
}
