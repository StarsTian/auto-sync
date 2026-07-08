// HTTP 路由处理函数：下载/上传/管理 API
//
// 路由设计：
//   GET  /d/{token}  下载文件/目录
//   GET  /u/{token}  上传表单 HTML
//   POST /u/{token}  接收上传文件（multipart）
//   GET  /health     健康检查
//
// 安全防护：
// - 文件名 sanitize 防 ../ 路径穿越 + Windows 保留名
// - 上传单文件大小限制 + 单次请求总大小限制
// - 下载 token 校验 + 原子计数（避免 TOCTOU 竞态）
// - 目录递归深度限制 + symlink 不跟随 + 文件数上限
// - 上传失败/中断时清理部分写入的文件

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Multipart, Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use futures_util::stream;
use tokio::io::AsyncReadExt;

use super::error::ShareError;
use super::store::{sanitize_filename, ShareKind, ShareManager};
use super::templates;
use crate::transfer::server::available_space;

const DOWNLOAD_CHUNK_SIZE: usize = 64 * 1024; // 64KB
/// 目录递归最大深度（防 symlink 循环和深层嵌套栈溢出）
const MAX_DIR_DEPTH: usize = 32;
/// 目录文件数上限（防百万文件 OOM）
const MAX_DIR_FILES: usize = 100_000;
/// 上传错误消息列表上限（防 OOM）
const MAX_UPLOAD_ERRORS: usize = 1000;

/// 共享状态：ShareManager + 配置
#[derive(Clone)]
pub struct AppState {
    pub manager: Arc<ShareManager>,
    /// 单文件上传大小上限
    pub max_upload_size: u64,
    /// 单次请求总上传大小上限（所有文件合计）
    pub max_total_upload_size: u64,
}

/// 健康检查
pub async fn health() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        templates::health_json(),
    )
}

/// 下载文件/目录
pub async fn download_handler(
    State(state): State<Arc<AppState>>,
    Path(token): Path<String>,
) -> Response {
    // 1. 原子校验 + 预扣下载次数（避免 TOCTOU 竞态）
    //    validate_and_increment 在同一把写锁内完成校验+计数，保证原子性
    let record = match state.manager.validate_and_increment(&token) {
        Ok(r) => r,
        Err(e) => return error_response(&e),
    };

    // 2. 根据 ShareKind 分发
    //    若分发失败（文件不存在等），回滚下载计数
    let result = match &record.kind {
        ShareKind::File { path, .. } => serve_file(path, &record.label).await,
        ShareKind::Dir { path, .. } => serve_dir(path, &record.label).await,
        ShareKind::Upload { .. } => {
            // 上传类型不提供下载，回滚计数
            state.manager.decrement_download(&token).ok();
            (
                StatusCode::BAD_REQUEST,
                Html(templates::error_page(400, "此链接为上传收件箱，不支持下载")),
            )
                .into_response()
        }
    };

    // 若下载失败（404/500），回滚下载计数，避免白白消耗用户配额
    let status = result.status();
    if status.is_client_error() || status.is_server_error() {
        let _ = state.manager.decrement_download(&token);
    }
    result
}

/// 上传表单页面（GET）
pub async fn upload_form_handler(
    State(state): State<Arc<AppState>>,
    Path(token): Path<String>,
) -> Response {
    let record = match state.manager.validate(&token) {
        Ok(r) => r,
        Err(e) => return error_response(&e),
    };
    match record.kind {
        ShareKind::Upload { .. } => {
            let html = templates::upload_form_page(&token, &record.label, state.max_upload_size);
            Html(html).into_response()
        }
        _ => (
            StatusCode::BAD_REQUEST,
            Html(templates::error_page(400, "此链接为下载链接，不支持上传")),
        )
            .into_response(),
    }
}

/// 接收上传文件（POST multipart）
pub async fn upload_receive_handler(
    State(state): State<Arc<AppState>>,
    Path(token): Path<String>,
    mut multipart: Multipart,
) -> Response {
    // 1. 校验 token
    let record = match state.manager.validate(&token) {
        Ok(r) => r,
        Err(e) => return error_response(&e),
    };
    let (dir, allow_overwrite) = match record.kind {
        ShareKind::Upload { dir, allow_overwrite } => (dir, allow_overwrite),
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Html(templates::error_page(400, "此链接为下载链接，不支持上传")),
            )
                .into_response();
        }
    };

    // 2. 确保目标目录存在
    if let Err(e) = tokio::fs::create_dir_all(&dir).await {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Html(templates::error_page(500, &format!("创建目录失败: {e}"))),
        )
            .into_response();
    }

    // 3. 检查磁盘空间（预估需要 max_total_upload_size）
    if let Ok(avail) = available_space(&dir) {
        if avail < state.max_total_upload_size {
            return (
                StatusCode::INSUFFICIENT_STORAGE,
                Html(templates::error_page(507, "磁盘空间不足")),
            )
                .into_response();
        }
    }

    // 4. 逐字段接收 multipart
    let mut file_count = 0usize;
    let mut total_bytes = 0u64;
    let mut errors: Vec<String> = Vec::new();

    while let Ok(Some(mut field)) = multipart.next_field().await {
        // 4.1 总上传大小检查（防多文件 OOM）
        if total_bytes >= state.max_total_upload_size {
            // 总量已达上限，丢弃剩余所有字段
            errors.push(format!(
                "总上传量已达上限 ({} bytes)，后续文件被拒绝",
                state.max_total_upload_size
            ));
            while multipart.next_field().await.is_ok() {}
            break;
        }

        let raw_name = field.name().unwrap_or("file").to_string();
        let filename = field
            .file_name()
            .map(|s| s.to_string())
            .unwrap_or_else(|| raw_name.clone());

        let safe_name = match sanitize_filename(&filename) {
            Ok(n) => n,
            Err(e) => {
                if errors.len() < MAX_UPLOAD_ERRORS {
                    errors.push(format!("文件名 '{filename}' 不安全: {e}"));
                }
                while field.chunk().await.is_ok() {}
                continue;
            }
        };

        let dest = if allow_overwrite {
            dir.join(&safe_name)
        } else {
            super::store::resolve_conflict(&dir, &safe_name)
        };

        // 标记是否成功完成，失败时清理文件
        let mut file_ok = false;
        let mut file = match tokio::fs::File::create(&dest).await {
            Ok(f) => Some(f),
            Err(e) => {
                if errors.len() < MAX_UPLOAD_ERRORS {
                    errors.push(format!("创建文件 '{safe_name}' 失败: {e}"));
                }
                while field.chunk().await.is_ok() {}
                continue;
            }
        };

        use tokio::io::AsyncWriteExt;
        let mut file_size = 0u64;
        let mut exceeded = false;
        let mut need_cleanup = false;

        loop {
            match field.chunk().await {
                Ok(Some(chunk)) => {
                    file_size += chunk.len() as u64;
                    // 单文件大小检查
                    if file_size > state.max_upload_size {
                        exceeded = true;
                        need_cleanup = true;
                        if errors.len() < MAX_UPLOAD_ERRORS {
                            errors.push(format!(
                                "文件 '{safe_name}' 超过单文件大小限制 ({} bytes)",
                                state.max_upload_size
                            ));
                        }
                        while field.chunk().await.is_ok() {}
                        break;
                    }
                    // 总大小检查
                    if total_bytes + file_size > state.max_total_upload_size {
                        need_cleanup = true;
                        if errors.len() < MAX_UPLOAD_ERRORS {
                            errors.push(format!(
                                "文件 '{safe_name}' 超过总上传上限 ({} bytes)",
                                state.max_total_upload_size
                            ));
                        }
                        while field.chunk().await.is_ok() {}
                        break;
                    }
                    if let Some(ref mut f) = file {
                        if let Err(e) = f.write_all(&chunk).await {
                            need_cleanup = true;
                            if errors.len() < MAX_UPLOAD_ERRORS {
                                errors.push(format!("写入 '{safe_name}' 失败: {e}"));
                            }
                            break;
                        }
                    }
                }
                Ok(None) => {
                    // 正常结束
                    file_ok = !exceeded && !need_cleanup;
                    break;
                }
                Err(e) => {
                    // 网络中断等错误：需要清理部分写入的文件
                    need_cleanup = true;
                    if errors.len() < MAX_UPLOAD_ERRORS {
                        errors.push(format!("读取 '{safe_name}' 数据失败: {e}"));
                    }
                    break;
                }
            }
        }

        // 关闭文件句柄
        if file_ok {
            if let Some(ref mut f) = file {
                let _ = f.sync_all().await;
            }
            file_count += 1;
            total_bytes += file_size;
            crate::logger::push_log(
                "INFO",
                &format!(
                    "分享上传: {safe_name} ({} bytes) -> {}",
                    file_size,
                    dest.display()
                ),
            );
        }

        // 清理失败文件（文件句柄已通过 take 或 scope 结束释放）
        if need_cleanup {
            drop(file.take());
            let _ = tokio::fs::remove_file(&dest).await;
        }
    }

    if file_count == 0 && !errors.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Html(templates::error_page(400, &errors.join("; "))),
        )
            .into_response();
    }

    let html = templates::upload_success_page(file_count, total_bytes);
    (StatusCode::OK, Html(html)).into_response()
}

/// 文件下载（流式）
async fn serve_file(path: &std::path::Path, label: &str) -> Response {
    let file = match tokio::fs::File::open(path).await {
        Ok(f) => f,
        Err(e) => {
            return (
                StatusCode::NOT_FOUND,
                Html(templates::error_page(404, &format!("文件不可读: {e}"))),
            )
                .into_response();
        }
    };

    let metadata = match file.metadata().await {
        Ok(m) => m,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Html(templates::error_page(500, "无法读取文件元信息")),
            )
                .into_response();
        }
    };
    let file_size = metadata.len();

    let filename = path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| label.to_string());
    let disposition = format!("attachment; filename*=UTF-8''{}", url_encode(&filename));

    // 流式响应：用 futures_util::stream 异步生成 chunk
    let body = Body::from_stream(stream::unfold(file, |mut file| async move {
        let mut buf = vec![0u8; DOWNLOAD_CHUNK_SIZE];
        match file.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok::<Vec<u8>, std::io::Error>(buf), file))
            }
            Err(e) => Some((Err(e), file)),
        }
    }));

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&disposition).unwrap(),
    );
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&file_size.to_string()).unwrap(),
    );
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));

    (StatusCode::OK, headers, body).into_response()
}

/// 目录下载（流式输出 JSON，避免全量加载到内存）
async fn serve_dir(path: &std::path::Path, label: &str) -> Response {
    let dir_name = path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| label.to_string());

    // 流式构建 JSON：先写头部，再逐文件写入，避免 OOM
    // 使用 async_stream 替代不可用的库，这里用 channel 方案
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(16);

    let base = path.to_path_buf();
    tokio::spawn(async move {
        let mut writer = JsonStreamWriter::new(tx);
        writer.write_all(b"{\"name\":\"").await;
        writer.write_all(&escape_json(&dir_name)).await;
        writer.write_all(b"\",\"files\":[").await;

        let mut count = 0usize;
        let mut error_occurred = false;
        if let Err(e) = collect_dir_streaming(&base, &base, 0, &mut writer, &mut count).await {
            // 收集出错时记录但继续关闭 JSON
            crate::logger::push_log("WARN", &format!("目录遍历出错: {e}"));
            error_occurred = true;
        }

        writer.write_all(b"]").await;
        if error_occurred {
            writer.write_all(b",\"truncated\":true").await;
        }
        writer.write_all(b"}").await;
        writer.close().await;
    });

    let body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// 流式 JSON 写入器（包装 channel sender）
struct JsonStreamWriter {
    tx: tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>,
}

impl JsonStreamWriter {
    fn new(tx: tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>) -> Self {
        Self { tx }
    }

    async fn write_all(&mut self, data: &[u8]) {
        if self.tx.send(Ok(data.to_vec())).await.is_err() {
            // 接收端关闭（客户端断开），忽略
        }
    }

    async fn close(self) {
        // tx drop 即关闭流
        drop(self.tx);
    }
}

/// 递归收集目录文件，流式写入 JSON（不跟随 symlink，有深度和数量限制）
async fn collect_dir_streaming(
    base: &std::path::Path,
    dir: &std::path::Path,
    depth: usize,
    writer: &mut JsonStreamWriter,
    count: &mut usize,
) -> std::io::Result<()> {
    if depth > MAX_DIR_DEPTH {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!("目录深度超过上限 {}", MAX_DIR_DEPTH),
        ));
    }

    let mut reader = tokio::fs::read_dir(dir).await?;
    let mut first = true;
    while let Some(entry) = reader.next_entry().await? {
        if *count >= MAX_DIR_FILES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("文件数超过上限 {}", MAX_DIR_FILES),
            ));
        }

        let path = entry.path();
        let file_type = entry.file_type().await?;
        // 不跟随 symlink（防 symlink 循环）
        if file_type.is_symlink() {
            continue;
        }
        if file_type.is_dir() {
            Box::pin(collect_dir_streaming(base, &path, depth + 1, writer, count)).await?;
        } else if file_type.is_file() {
            if let Ok(meta) = entry.metadata().await {
                if let Ok(rel) = path.strip_prefix(base) {
                    if !first {
                        writer.write_all(b",").await;
                    }
                    first = false;
                    let rel_str = rel.to_string_lossy();
                    writer.write_all(b"{\"path\":\"").await;
                    writer.write_all(&escape_json(&rel_str)).await;
                    writer.write_all(b"\",\"size\":").await;
                    writer.write_all(meta.len().to_string().as_bytes()).await;
                    writer.write_all(b"}").await;
                    *count += 1;
                }
            }
        }
    }
    Ok(())
}

/// JSON 字符串转义
fn escape_json(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.len() + 8);
    for c in s.chars() {
        match c {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                out.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes());
            }
            c => out.extend_from_slice(c.encode_utf8(&mut [0u8; 4]).as_bytes()),
        }
    }
    out
}

/// 错误响应
fn error_response(e: &ShareError) -> Response {
    let (status, msg) = match e {
        ShareError::NotFound(_) => (StatusCode::NOT_FOUND, "分享链接不存在或已被删除"),
        ShareError::Expired(_) => (StatusCode::GONE, "分享链接已过期"),
        ShareError::Disabled(_) => (StatusCode::GONE, "分享链接已被禁用"),
        ShareError::MaxDownloadsReached(_) => (StatusCode::GONE, "分享链接已达最大下载次数"),
        ShareError::FileUnreadable(_) => (StatusCode::NOT_FOUND, "文件不存在或不可读"),
        ShareError::InsufficientSpace => (StatusCode::INSUFFICIENT_STORAGE, "磁盘空间不足"),
        ShareError::FileTooLarge { .. } => (StatusCode::PAYLOAD_TOO_LARGE, "文件过大"),
        ShareError::PathTraversal(_) => (StatusCode::BAD_REQUEST, "文件名不安全"),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "服务器内部错误"),
    };
    let html = templates::error_page(status.as_u16(), msg);
    (status, Html(html)).into_response()
}

/// URL 编码（RFC 5987，用于 Content-Disposition filename*）
fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 3);
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}
