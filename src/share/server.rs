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
    stats: super::store::StatsManager,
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
                    stats: Arc::new(stats),
                    max_upload_size,
                    max_total_upload_size,
                });

                let app = Router::new()
                    .route("/health", get(super::handlers::health))
                    .route("/d/:token", get(super::handlers::download_handler))
                    .route("/u/:token", get(super::handlers::upload_form_handler))
                    .route("/u/:token", post(super::handlers::upload_receive_handler))
                    .route("/meta/:token", get(super::handlers::meta_handler))
                    .route("/stats", get(super::handlers::stats_handler))
                    .route("/", get(root_handler))
                    // 禁用 axum 默认的 2MB body 限制（Multipart 提取器会通过
                    // with_limited_body() 应用此限制），改用 RequestBodyLimitLayer
                    // 在 HTTP 层面限制总上传大小。若不禁用，超过 2MB 的文件上传
                    // 会被 Multipart 提取器拒绝（413），且 handler 不会执行，
                    // 导致无错误日志。
                    .layer(axum::extract::DefaultBodyLimit::disable())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::share::store::{ShareKind, ShareManager, StatsManager};

    /// 回归测试：启动完整 share server，验证 /d/:token 路由能命中 handler
    #[tokio::test]
    async fn test_download_route_matches() {
        let mut tmp_path = std::env::temp_dir();
        tmp_path.push(format!("autosync_test_{}.txt", std::process::id()));
        std::fs::write(&tmp_path, b"hello world").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::File {
                    path: tmp_path.clone(),
                    size: 11,
                    hash: String::new(),
                },
                None,
                None,
                "test".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();

        let client = reqwest::Client::new();

        let resp = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap();
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        assert_eq!(status, 200, "/d/{{token}} 应返回 200，实际: {}", status);
        assert_eq!(body, "hello world", "下载内容应匹配");

        let _ = stop_tx.send(());
        let _ = std::fs::remove_file(&tmp_path);
    }

    /// 文件下载深度测试：中文文件名、Content-Disposition、Content-Type、Content-Length
    #[tokio::test]
    async fn test_file_download_chinese_filename() {
        let mut tmp_path = std::env::temp_dir();
        tmp_path.push(format!("autosync_中文文件_{}.txt", std::process::id()));
        let content = "中文内容测试 content";
        std::fs::write(&tmp_path, content.as_bytes()).unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::File {
                    path: tmp_path.clone(),
                    size: content.len() as u64,
                    hash: String::new(),
                },
                None,
                None,
                "中文测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let resp = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap();

        let status = resp.status();
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .map(|v| v.to_str().unwrap_or("").to_string())
            .unwrap_or_default();
        let disposition = resp
            .headers()
            .get(reqwest::header::CONTENT_DISPOSITION)
            .map(|v| v.to_str().unwrap_or("").to_string())
            .unwrap_or_default();
        let content_length = resp
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .map(|v| v.to_str().unwrap_or("").to_string())
            .unwrap_or_default();
        let body = resp.bytes().await.unwrap_or_default();

        println!(
            "[file-cn] status={} ct={} cd={} cl={} bl={}",
            status, content_type, disposition, content_length, body.len()
        );

        assert_eq!(status, 200, "状态码应为 200");
        assert_eq!(
            content_type, "application/octet-stream",
            "Content-Type 应为 octet-stream"
        );
        assert!(
            disposition.contains("attachment"),
            "Content-Disposition 应含 attachment，实际: {}",
            disposition
        );
        assert!(
            disposition.contains("UTF-8") || disposition.contains("filename"),
            "Content-Disposition 应含文件名信息，实际: {}",
            disposition
        );
        assert_eq!(
            content_length,
            content.len().to_string(),
            "Content-Length 应匹配文件大小"
        );
        assert_eq!(
            body.as_ref(),
            content.as_bytes(),
            "下载内容应完全匹配"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_file(&tmp_path);
    }

    /// 目录下载深度测试：嵌套结构、中文文件名、网盘式当前层级列表验证
    #[tokio::test]
    async fn test_dir_download_structure() {
        // 创建嵌套目录结构
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_test_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        // 文件1：根目录普通文件
        let f1 = base.join("file1.txt");
        std::fs::write(&f1, b"file1 content").unwrap();

        // 文件2：子目录中文文件名
        let subdir = base.join("子目录");
        std::fs::create_dir_all(&subdir).unwrap();
        let f2 = subdir.join("中文文件.txt");
        std::fs::write(&f2, "中文内容".as_bytes()).unwrap();

        // 文件3：更深层级
        let deep = subdir.join("nested");
        std::fs::create_dir_all(&deep).unwrap();
        let f3 = deep.join("deep.bin");
        std::fs::write(&f3, b"\x00\x01\x02\x03").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 3,
                    total_size: 100,
                },
                None,
                None,
                "目录测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let resp = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap();

        let status = resp.status();
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .map(|v| v.to_str().unwrap_or("").to_string())
            .unwrap_or_default();
        let body = resp.text().await.unwrap_or_default();

        println!("[dir] status={} body_len={}", status, body.len());

        assert_eq!(status, 200, "目录下载状态码应为 200");
        assert!(
            content_type.contains("text/html"),
            "目录下载 Content-Type 应为 text/html，实际: {}",
            content_type
        );

        // 验证 HTML 结构：当前层级列表 + 子目录入口
        assert!(body.contains("class=\"listing\""), "应含当前层级列表容器");
        assert!(
            body.contains("href=\"/d/"),
            "应包含文件下载链接"
        );
        assert!(
            body.contains("file1.txt</a>"),
            "应包含根目录文件 file1.txt"
        );
        assert!(
            body.contains("?dir=%E5%AD%90%E7%9B%AE%E5%BD%95"),
            "应包含进入子目录的导航链接"
        );
        assert!(
            !body.contains("deep.bin</a>"),
            "根目录页不应直接展示深层目录中的文件"
        );
        assert!(
            !body.contains("中文文件.txt</a>"),
            "根目录页不应直接展开子目录文件"
        );

        // 关键检查：网盘式目录页仍应保留单文件下载和 ZIP 下载能力
        assert!(
            body.contains("<a href") || body.contains("entry-title"),
            "应包含文件下载链接 <a href>"
        );
        assert!(
            body.contains("zip=1"),
            "应包含 ZIP 下载按钮链接 zip=1"
        );
        assert!(
            body.contains("?file="),
            "应包含单文件下载链接 ?file="
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 目录下载页不应把深层文件在根目录直接展开，而应通过目录导航进入
    #[tokio::test]
    async fn test_dir_download_renders_folder_tree() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_tree_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        std::fs::write(base.join("root.txt"), b"root").unwrap();

        let subdir = base.join("子目录");
        std::fs::create_dir_all(&subdir).unwrap();
        std::fs::write(subdir.join("中文文件.txt"), "中文内容".as_bytes()).unwrap();

        let nested = subdir.join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("deep.bin"), b"deep").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 3,
                    total_size: 12,
                },
                None,
                None,
                "目录树测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let body = reqwest::Client::new()
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(
            body.contains("?dir=%E5%AD%90%E7%9B%AE%E5%BD%95"),
            "应把子目录渲染为可进入的文件夹入口"
        );
        assert!(
            !body.contains("?dir=%E5%AD%90%E7%9B%AE%E5%BD%95%2Fnested"),
            "根目录页不应直接展示深层目录入口"
        );
        assert!(
            !body.contains("中文文件.txt</a>"),
            "根目录页不应直接展开子目录中的文件"
        );
        assert!(
            !body.contains("deep.bin</a>"),
            "根目录页不应直接展开深层文件"
        );
        assert!(
            !body.contains("子目录/nested/deep.bin"),
            "页面不应把深层文件以扁平完整路径直接展示"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 目录下载页应像网盘一样按当前层级浏览，并支持进入子目录和面包屑导航
    #[tokio::test]
    async fn test_dir_download_supports_cloud_style_navigation() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_nav_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        std::fs::write(base.join("root.txt"), b"root").unwrap();

        let subdir = base.join("docs");
        std::fs::create_dir_all(&subdir).unwrap();
        std::fs::write(subdir.join("readme.md"), b"hello").unwrap();

        let nested = subdir.join("images");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("logo.png"), b"png").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 3,
                    total_size: 12,
                },
                None,
                None,
                "网盘目录测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let root_body = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(
            root_body.contains("docs</a>"),
            "根目录页应显示子文件夹入口"
        );
        assert!(
            root_body.contains("?dir=docs"),
            "子文件夹应可点击进入"
        );
        assert!(
            root_body.contains("root.txt</a>"),
            "根目录文件应显示在当前层级"
        );
        assert!(
            !root_body.contains("logo.png</a>"),
            "根目录页不应直接把深层文件全部展开"
        );

        let docs_body = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?dir=docs",
                port, record.token
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(
            docs_body.contains("全部文件"),
            "子目录页应显示返回根目录的面包屑"
        );
        assert!(
            docs_body.contains("docs"),
            "子目录页应显示当前目录名称"
        );
        assert!(
            docs_body.contains("readme.md</a>"),
            "子目录页应展示当前目录下的文件"
        );
        assert!(
            docs_body.contains("?dir=docs%2Fimages"),
            "子目录页应支持继续进入更深层目录"
        );
        assert!(
            !docs_body.contains("root.txt</a>"),
            "进入子目录后不应继续展示根目录文件"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 目录页中的文件夹应支持直接下载当前文件夹 ZIP，而不必先进入目录
    #[tokio::test]
    async fn test_dir_download_supports_folder_direct_zip_download() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_folder_zip_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let subdir = base.join("docs");
        std::fs::create_dir_all(&subdir).unwrap();
        std::fs::write(subdir.join("readme.md"), b"hello docs").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 1,
                    total_size: 10,
                },
                None,
                None,
                "文件夹直接下载".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let root_body = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(
            root_body.contains("?dir=docs&amp;zip=1") || root_body.contains("?dir=docs&zip=1"),
            "文件夹行应提供直接下载当前文件夹 ZIP 的入口"
        );

        let resp = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?dir=docs&zip=1",
                port, record.token
            ))
            .send()
            .await
            .unwrap();

        assert_eq!(resp.status(), 200, "文件夹直接 ZIP 下载应返回 200");
        assert_eq!(
            resp.headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or(""),
            "application/zip",
            "文件夹直接下载应返回 ZIP 响应"
        );

        let body = resp.bytes().await.unwrap();
        let cursor = std::io::Cursor::new(body.to_vec());
        let mut archive = zip::ZipArchive::new(cursor).expect("应能解析为合法 ZIP");

        let mut found_readme = false;
        for i in 0..archive.len() {
            let mut file = archive.by_index(i).unwrap();
            if file.name() == "readme.md" {
                let mut buf = Vec::new();
                std::io::copy(&mut file, &mut buf).unwrap();
                assert_eq!(buf, b"hello docs");
                found_readme = true;
            }
        }
        assert!(found_readme, "文件夹 ZIP 应包含目录中的文件");

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 网盘式目录页应显示返回上一级入口和文件夹摘要信息
    #[tokio::test]
    async fn test_dir_download_shows_parent_link_and_folder_summary() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_summary_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let docs = base.join("docs");
        std::fs::create_dir_all(&docs).unwrap();
        std::fs::write(docs.join("a.txt"), b"abc").unwrap();
        std::fs::write(docs.join("b.txt"), b"defg").unwrap();

        let inner = docs.join("inner");
        std::fs::create_dir_all(&inner).unwrap();
        std::fs::write(inner.join("c.txt"), b"xyz").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 3,
                    total_size: 10,
                },
                None,
                None,
                "目录增强测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let root_body = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(
            root_body.contains("3 个文件"),
            "根目录中的文件夹行应展示递归文件数量摘要"
        );
        assert!(
            root_body.contains("10 B"),
            "根目录中的文件夹行应展示总大小摘要"
        );

        let docs_body = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?dir=docs",
                port, record.token
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(
            docs_body.contains("返回上一级"),
            "子目录页应提供显式返回上一级入口"
        );
        assert!(
            docs_body.contains("?dir=") || docs_body.contains(&format!("/d/{}", record.token)),
            "返回上一级入口应包含可点击链接"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 网盘式目录页应显示当前目录统计、修改时间，并支持大小/时间排序
    #[tokio::test]
    async fn test_dir_download_supports_stats_and_sorting() {
        fn write_with_mtime(path: &std::path::Path, content: &[u8], modified: std::time::SystemTime) {
            std::fs::write(path, content).unwrap();
            let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            file.set_modified(modified).unwrap();
        }

        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_sort_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let docs = base.join("docs");
        std::fs::create_dir_all(&docs).unwrap();
        std::fs::write(docs.join("nested.txt"), b"dd").unwrap();

        let older = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        let newer = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000);
        write_with_mtime(&base.join("alpha.txt"), b"abc", older);
        write_with_mtime(&base.join("zeta.txt"), b"12345678", newer);

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 3,
                    total_size: 13,
                },
                None,
                None,
                "目录排序测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let root_body = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(root_body.contains("当前目录"), "目录页应显示当前目录统计标题");
        assert!(root_body.contains("1 个文件夹"), "目录页应显示当前层文件夹数");
        assert!(root_body.contains("2 个文件"), "目录页应显示当前层文件数");
        assert!(root_body.contains("修改于"), "目录页应显示条目修改时间");

        let size_sorted_body = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?sort=size_desc",
                port, record.token
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let zeta_index = size_sorted_body.find("zeta.txt</a>").unwrap();
        let alpha_index = size_sorted_body.find("alpha.txt</a>").unwrap();
        assert!(
            zeta_index < alpha_index,
            "按大小降序时，大文件应排在小文件前面"
        );

        let time_sorted_body = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?sort=time_desc",
                port, record.token
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let newer_index = time_sorted_body.find("zeta.txt</a>").unwrap();
        let older_index = time_sorted_body.find("alpha.txt</a>").unwrap();
        assert!(
            newer_index < older_index,
            "按时间降序时，较新的文件应排在较旧文件前面"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 网盘式目录页应显示列表表头，并支持当前目录关键字搜索
    #[tokio::test]
    async fn test_dir_download_supports_table_header_and_search() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_search_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        std::fs::write(base.join("alpha.txt"), b"aaa").unwrap();
        std::fs::write(base.join("beta.txt"), b"bbb").unwrap();
        std::fs::create_dir_all(base.join("design-docs")).unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 2,
                    total_size: 6,
                },
                None,
                None,
                "目录搜索测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let root_body = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(root_body.contains("名称"), "目录页应显示名称表头");
        assert!(root_body.contains("修改时间"), "目录页应显示修改时间表头");
        assert!(root_body.contains("大小"), "目录页应显示大小表头");
        assert!(root_body.contains("操作"), "目录页应显示操作表头");
        assert!(root_body.contains("搜索当前目录"), "目录页应显示搜索框");

        let search_body = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?q=beta",
                port, record.token
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(search_body.contains("beta.txt</a>"), "搜索结果应保留命中文件");
        assert!(
            !search_body.contains("alpha.txt</a>"),
            "搜索结果不应包含未命中的文件"
        );
        assert!(
            !search_body.contains("design-docs</a>"),
            "搜索结果不应包含未命中的文件夹"
        );

        let empty_body = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?q=missing",
                port, record.token
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(
            empty_body.contains("没有找到匹配项"),
            "搜索无结果时应给出明确提示"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 目录下载：空目录测试
    #[tokio::test]
    async fn test_dir_download_empty() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_empty_dir_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 0,
                    total_size: 0,
                },
                None,
                None,
                "空目录".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let resp = client
            .get(format!("http://127.0.0.1:{}/d/{}", port, record.token))
            .send()
            .await
            .unwrap();

        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        println!("[empty-dir] status={} body_len={}", status, body.len());

        assert_eq!(status, 200, "空目录也应返回 200");
        assert!(
            body.contains("空") || body.contains("empty") || body.contains("0 个文件"),
            "空目录应提示为空"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 目录单文件下载：?file=file1.txt → 200 + 文件内容
    #[tokio::test]
    async fn test_dir_single_file_download() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_single_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let f1 = base.join("file1.txt");
        std::fs::write(&f1, b"file1 content").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 1,
                    total_size: 13,
                },
                None,
                None,
                "单文件下载测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let resp = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?file=file1.txt",
                port, record.token
            ))
            .send()
            .await
            .unwrap();

        let status = resp.status();
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .map(|v| v.to_str().unwrap_or("").to_string())
            .unwrap_or_default();
        let body = resp.bytes().await.unwrap_or_default();

        println!(
            "[single-file] status={} ct={} bl={}",
            status,
            content_type,
            body.len()
        );

        assert_eq!(status, 200, "单文件下载状态码应为 200");
        assert_eq!(
            content_type, "application/octet-stream",
            "Content-Type 应为 octet-stream"
        );
        assert_eq!(
            body.as_ref(),
            b"file1 content",
            "下载内容应匹配文件内容"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 目录路径穿越防护：?file=../../../etc/passwd → 400
    #[tokio::test]
    async fn test_dir_path_traversal_blocked() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_traversal_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let f1 = base.join("file1.txt");
        std::fs::write(&f1, b"file1 content").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 1,
                    total_size: 13,
                },
                None,
                None,
                "路径穿越测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let resp = client
            .get(format!(
                "http://127.0.0.1:{}/d/{}?file=../../../etc/passwd",
                port, record.token
            ))
            .send()
            .await
            .unwrap();

        let status = resp.status();
        println!("[traversal] status={}", status);

        assert_eq!(
            status,
            400,
            "路径穿越请求应返回 400，而不是 200"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 目录 ZIP 下载：?zip=1 → 200 + application/zip + 可解压验证内容
    #[tokio::test]
    async fn test_dir_zip_download() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_dir_zip_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let f1 = base.join("file1.txt");
        std::fs::write(&f1, b"file1 content").unwrap();

        let subdir = base.join("subdir");
        std::fs::create_dir_all(&subdir).unwrap();
        let f2 = subdir.join("file2.txt");
        std::fs::write(&f2, b"file2 content").unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Dir {
                    path: base.clone(),
                    file_count: 2,
                    total_size: 26,
                },
                None,
                None,
                "ZIP下载测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) =
            start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();

        let resp = client
            .get(format!("http://127.0.0.1:{}/d/{}?zip=1", port, record.token))
            .send()
            .await
            .unwrap();

        let status = resp.status();
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .map(|v| v.to_str().unwrap_or("").to_string())
            .unwrap_or_default();
        let body = resp.bytes().await.unwrap_or_default();

        println!(
            "[zip] status={} ct={} bl={}",
            status,
            content_type,
            body.len()
        );

        assert_eq!(status, 200, "ZIP 下载状态码应为 200");
        assert_eq!(
            content_type, "application/zip",
            "Content-Type 应为 application/zip"
        );
        assert!(body.len() > 4, "ZIP body 不应为空");

        // 用 zip crate 解压验证内容
        let cursor = std::io::Cursor::new(body.to_vec());
        let mut archive = zip::ZipArchive::new(cursor).expect("应能解析为合法 ZIP");

        let mut found_file1 = false;
        let mut found_file2 = false;
        for i in 0..archive.len() {
            let mut file = archive.by_index(i).unwrap();
            let name = file.name().to_string();
            let mut buf = Vec::new();
            std::io::copy(&mut file, &mut buf).unwrap();
            if name == "file1.txt" {
                assert_eq!(buf, b"file1 content", "file1.txt 内容应匹配");
                found_file1 = true;
            } else if name == "subdir/file2.txt" {
                assert_eq!(buf, b"file2 content", "file2.txt 内容应匹配");
                found_file2 = true;
            }
        }
        assert!(found_file1, "ZIP 应包含 file1.txt");
        assert!(found_file2, "ZIP 应包含 subdir/file2.txt");

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 上传回归：非法文件名应快速返回 400，不能因为丢弃 multipart 剩余流而卡住请求
    #[tokio::test]
    async fn test_upload_invalid_filename_returns_400_without_hanging() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_upload_invalid_name_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Upload {
                    dir: base.clone(),
                    allow_overwrite: false,
                },
                None,
                None,
                "上传非法文件名测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let (port, stop_tx) = start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, 32 * 1024 * 1024).unwrap();
        let client = reqwest::Client::new();
        let boundary = "autosync-boundary-invalid";
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"\"\r\nContent-Type: text/plain\r\n\r\nhello\r\n--{boundary}--\r\n"
        );

        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client
                .post(format!("http://127.0.0.1:{}/u/{}", port, record.token))
                .header(
                    reqwest::header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(body)
                .send(),
        )
        .await;

        let resp = resp.expect("请求不应卡住超时").unwrap();
        assert_eq!(resp.status(), 400, "非法文件名应返回 400");

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// 上传回归：磁盘空间检查应基于本次实际写入量，而不是配置的总上传上限
    #[tokio::test]
    async fn test_upload_tiny_file_not_blocked_by_large_total_limit() {
        let mut base = std::env::temp_dir();
        base.push(format!("autosync_upload_tiny_file_{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();

        let mgr = ShareManager::new_in_memory();
        let record = mgr
            .create_share(
                ShareKind::Upload {
                    dir: base.clone(),
                    allow_overwrite: false,
                },
                None,
                None,
                "上传空间判断测试".to_string(),
                None,
                None,
            )
            .unwrap();

        let huge_total_limit = u64::MAX / 4;
        let (port, stop_tx) = start_share_server(mgr, StatsManager::load(std::path::PathBuf::from("/dev/null")), 0, 1024 * 1024, huge_total_limit).unwrap();
        let client = reqwest::Client::new();
        let boundary = "autosync-boundary-tiny";
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"tiny.txt\"\r\nContent-Type: text/plain\r\n\r\ntiny\r\n--{boundary}--\r\n"
        );

        let resp = client
            .post(format!("http://127.0.0.1:{}/u/{}", port, record.token))
            .header(
                reqwest::header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(body)
            .send()
            .await
            .unwrap();

        assert_eq!(
            resp.status(),
            200,
            "小文件上传不应因为 max_total_upload_size 很大而被误判为磁盘不足"
        );
        assert_eq!(
            std::fs::read(base.join("tiny.txt")).unwrap(),
            b"tiny",
            "上传文件应成功落盘"
        );

        let _ = stop_tx.send(());
        let _ = std::fs::remove_dir_all(&base);
    }
}
