// axum HTTP 服务器：启动/停止
//
// 复用项目后台线程模式（与 transfer/server.rs 一致）：
//   std::thread + 独立 tokio runtime + oneshot stop signal + crossbeam 启动结果回传

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use axum::routing::{get, post};
use axum::Router;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use super::error::{Result, ShareError};
use super::handlers::AppState;
use super::store::ShareManager;

/// 分享服务停止信号发送端：调用 send(()) 即可触发优雅关闭
pub type ShareStopTx = oneshot::Sender<()>;

/// 启动分享 HTTP 服务器
///
/// 返回 (端口, 停止信号发送端)。
/// 调用方持有 `ShareStopTx`，需要停止时调用 `send(())`，后台线程会优雅关闭。
///
/// - `manager`: 分享记录管理器
/// - `port`: 监听端口（0 = 随机）
/// - `max_upload_size`: 单文件上传大小上限（字节）
/// - `max_total_upload_size`: 单次请求总上传大小上限（字节）
pub fn start_share_server(
    manager: ShareManager,
    port: u16,
    max_upload_size: u64,
    max_total_upload_size: u64,
) -> Result<(u16, ShareStopTx)> {
    let (port_tx, port_rx) = std::sync::mpsc::channel::<std::result::Result<(u16, ShareStopTx), String>>();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();

    let manager = Arc::new(manager);
    let manager_for_thread = manager.clone();

    thread::Builder::new()
        .name("share-server".to_string())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = port_tx.send(Err(e.to_string()));
                    return;
                }
            };
            rt.block_on(async move {
                let bind_addr = format!("0.0.0.0:{}", port);
                let listener = match TcpListener::bind(&bind_addr).await {
                    Ok(l) => l,
                    Err(e) => {
                        let _ = port_tx.send(Err(e.to_string()));
                        return;
                    }
                };
                let actual_port = match listener.local_addr() {
                    Ok(a) => a.port(),
                    Err(e) => {
                        let _ = port_tx.send(Err(e.to_string()));
                        return;
                    }
                };

                let state = Arc::new(AppState {
                    manager: manager_for_thread,
                    max_upload_size,
                    max_total_upload_size,
                });

                let app = Router::new()
                    .route("/health", get(super::handlers::health))
                    .route("/d/{token}", get(super::handlers::download_handler))
                    .route("/u/{token}", get(super::handlers::upload_form_handler))
                    .route("/u/{token}", post(super::handlers::upload_receive_handler))
                    .route("/", get(root_handler))
                    // 取消 axum 默认的 2MB body 限制，改用自定义限制
                    // 上传路由的 multipart 由 handler 内部逐块检查大小
                    // 下载路由不涉及 body 读取
                    .layer(tower_http::limit::RequestBodyLimitLayer::new(
                        max_total_upload_size as usize,
                    ))
                    .with_state(state);

                // 回传端口和停止信号发送端
                if port_tx.send(Ok((actual_port, stop_tx))).is_err() {
                    return;
                }

                let shutdown = async move {
                    let _ = stop_rx.await;
                };
                if let Err(e) = axum::serve(listener, app)
                    .with_graceful_shutdown(shutdown)
                    .await
                {
                    crate::logger::push_log("ERROR", &format!("分享服务异常退出: {e}"));
                }
            });
        })
        .map_err(|e| ShareError::Http(format!("启动分享服务线程失败: {e}")))?;

    let (actual_port, stop_tx) = port_rx
        .recv_timeout(Duration::from_secs(10))
        .map_err(|_| ShareError::StartTimeout)?
        .map_err(ShareError::Http)?;

    Ok((actual_port, stop_tx))
}

/// 根路径：返回服务信息
async fn root_handler() -> impl axum::response::IntoResponse {
    (
        axum::http::StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        r#"{"service":"AutoSync Share","version":"1.0"}"#,
    )
}
