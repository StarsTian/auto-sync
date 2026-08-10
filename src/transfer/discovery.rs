// mDNS 设备发现：注册本机服务 + 浏览同网段其他 AutoSync 实例
//
// 服务类型：_autosync._tcp.local.
// TXT 记录：device_name=<用户可读名>, protocol_version=1
//
// 发现逻辑在独立 std::thread 中运行（mdns-sd 的 browse 返回同步 flume::Receiver），
// 设备列表变化时通过 crossbeam channel 推送到主线程。

use std::collections::HashMap;
use std::thread;
use std::time::{Duration, Instant};

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};

use super::error::{Result, TransferError};

/// mDNS 服务类型
pub const SERVICE_TYPE: &str = "_autosync._tcp.local.";

/// 当前协议版本，握手时校验
pub const PROTOCOL_VERSION: u16 = 2;

/// 设备列表最大容量，防止恶意广播或大量服务导致 OOM
const MAX_DEVICES: usize = 100;

/// 设备列表推送节流间隔：即使事件频繁，也至少间隔此时间才推送一次
const PUSH_THROTTLE: Duration = Duration::from_millis(500);

/// 发现的设备
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct DiscoveredDevice {
    /// 设备名（TXT 记录 device_name）
    pub name: String,
    /// IP 地址（取首个 IPv4）
    pub address: String,
    /// TCP 端口（SRV 记录）
    pub port: u16,
    /// 协议版本
    pub protocol_version: u16,
    /// 接收方握手令牌
    pub auth_token: String,
}

/// 发现句柄：主线程持有，drop 时停止发现
pub struct DiscoveryHandle {
    /// 发送 () 立即停止发现线程
    stop_tx: Option<std::sync::mpsc::Sender<()>>,
    /// 发现线程句柄
    handle: Option<thread::JoinHandle<()>>,
}

impl DiscoveryHandle {
    /// 停止发现并等待线程退出
    pub fn stop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for DiscoveryHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// 启动 mDNS 发现：注册本机服务 + 浏览其他设备。
/// `update_tx` 在设备列表变化时推送最新列表（全量替换，非增量）。
pub fn start(
    device_name: &str,
    port: u16,
    auth_token: &str,
    update_tx: crossbeam_channel::Sender<Vec<DiscoveredDevice>>,
) -> Result<DiscoveryHandle> {
    let daemon = ServiceDaemon::new().map_err(|e| TransferError::Mdns(e.to_string()))?;

    // 注册本机服务：enable_addr_auto 让库自动检测本机 IP
    let mut txt: HashMap<String, String> = HashMap::new();
    txt.insert("device_name".to_string(), device_name.to_string());
    txt.insert(
        "protocol_version".to_string(),
        PROTOCOL_VERSION.to_string(),
    );
    txt.insert("auth_token".to_string(), auth_token.to_string());
    // my_name 用设备名的合法化形式（mDNS 实例名不能含点）
    let instance = sanitize_instance_name(device_name);
    let service_info = ServiceInfo::new(SERVICE_TYPE, &instance, "autosync-host", "", port, txt)
        .map_err(|e| TransferError::Mdns(e.to_string()))?
        .enable_addr_auto();
    daemon
        .register(service_info)
        .map_err(|e| TransferError::Mdns(e.to_string()))?;

    // 浏览同类型服务
    let receiver = daemon
        .browse(SERVICE_TYPE)
        .map_err(|e| TransferError::Mdns(e.to_string()))?;

    let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();

    let handle = thread::Builder::new()
        .name("mdns-discovery".to_string())
        .spawn(move || {
            let mut devices: HashMap<String, DiscoveredDevice> = HashMap::new();
            // 节流：记录上次推送时间，避免高频事件导致主线程 busy loop
            let mut last_push = Instant::now() - PUSH_THROTTLE;
            // 标记是否有待推送的变更（节流窗口内积压的事件）
            let mut dirty = false;
            loop {
                // 1. 优先检查停止信号（放在循环开头，确保 timeout 路径也能退出）
                if stop_rx.try_recv().is_ok() {
                    break;
                }
                // 2. 用短 timeout 轮询 mDNS 事件
                match receiver.recv_timeout(Duration::from_millis(200)) {
                    Ok(event) => match event {
                        ServiceEvent::ServiceResolved(info) => {
                            let fullname = info.get_fullname().to_string();
                            let name = info
                                .get_property_val_str("device_name")
                                .map(|s| s.to_string())
                                .unwrap_or_else(|| {
                                    // 退回到实例名（去掉 .前面的部分）
                                    fullname.split('.').next().unwrap_or("unknown").to_string()
                                });
                            let protocol_version = info
                                .get_property_val_str("protocol_version")
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(0);
                            let auth_token = info
                                .get_property_val_str("auth_token")
                                .map(|s| s.to_string())
                                .unwrap_or_default();
                            // 取首个非回环 IPv4 地址（过滤 127.0.0.1 等回环地址，避免发现自己）
                            let address = info
                                .get_addresses()
                                .iter()
                                .find_map(|a| match a {
                                    std::net::IpAddr::V4(v4) if !v4.is_loopback() => {
                                        Some(v4.to_string())
                                    }
                                    _ => None,
                                })
                                .unwrap_or_default();
                            if address.is_empty() {
                                continue;
                            }
                            // 容量保护：超过上限时拒绝新设备，防止 OOM
                            if devices.len() >= MAX_DEVICES && !devices.contains_key(&fullname) {
                                continue;
                            }
                            devices.insert(
                                fullname,
                                DiscoveredDevice {
                                    name,
                                    address,
                                    port: info.get_port(),
                                    protocol_version,
                                    auth_token,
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
                    Err(flume::RecvTimeoutError::Timeout) => {
                        // timeout 时若有积压变更且超过节流间隔，则推送
                    }
                    Err(_) => break,
                }
                // 3. 节流推送：有变更且距上次推送超过节流间隔才实际推送
                if dirty && last_push.elapsed() >= PUSH_THROTTLE {
                    push_update(&update_tx, &devices);
                    dirty = false;
                    last_push = Instant::now();
                }
            }
            // 停止前注销本机服务（best effort）
            let _ = daemon.unregister(&format!("{}.{}", instance, SERVICE_TYPE));
        })
        .map_err(|e| TransferError::Mdns(format!("启动发现线程失败: {e}")))?;

    Ok(DiscoveryHandle {
        stop_tx: Some(stop_tx),
        handle: Some(handle),
    })
}

/// 推送全量设备列表到主线程（try_send 满时丢弃，避免阻塞发现线程）
fn push_update(
    tx: &crossbeam_channel::Sender<Vec<DiscoveredDevice>>,
    devices: &HashMap<String, DiscoveredDevice>,
) {
    let list: Vec<DiscoveredDevice> = devices.values().cloned().collect();
    let _ = tx.try_send(list);
}

/// mDNS 实例名只允许字母数字与连字符，点会导致域名解析错误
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
