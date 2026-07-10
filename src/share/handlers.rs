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
use axum::extract::{Multipart, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use futures_util::stream;
use serde::Deserialize;
use tokio::io::AsyncReadExt;

use super::error::ShareError;
use super::store::{sanitize_filename, ShareKind, ShareManager};
use super::templates;
use crate::transfer::server::available_space;

const DOWNLOAD_CHUNK_SIZE: usize = 64 * 1024; // 64KB

/// 查询参数：?pwd=xxx 用于密码校验
#[derive(Deserialize)]
pub struct PwdQuery {
    pub pwd: Option<String>,
}

/// 查询参数（目录下载）：?pwd=xxx &file=相对路径 &zip=1
#[derive(Deserialize)]
pub struct DirQuery {
    pub pwd: Option<String>,
    pub file: Option<String>,
    pub zip: Option<String>,
}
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
    Query(query): Query<DirQuery>,
) -> Response {
    let pwd = query.pwd.as_deref();
    // 1. 原子校验 + 预扣下载次数（避免 TOCTOU 竞态）+ 密码校验
    let record = match state.manager.validate_and_increment(&token, pwd) {
        Ok(r) => r,
        Err(e) => return error_response(&e, &token, "download"),
    };

    // 2. 根据 ShareKind 分发
    //    若分发失败（文件不存在等），回滚下载计数
    let result = match &record.kind {
        ShareKind::File { path, .. } => serve_file(path, &record.label).await,
        ShareKind::Dir { path, .. } => {
            if query.zip.is_some() {
                serve_dir_zip(path, &record.label).await
            } else if let Some(rel) = &query.file {
                serve_dir_file(path, rel).await
            } else {
                serve_dir(path, &record.label, &token).await
            }
        }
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
    Query(query): Query<PwdQuery>,
) -> Response {
    let pwd = query.pwd.as_deref();
    let record = match state.manager.validate_with_password(&token, pwd) {
        Ok(r) => r,
        Err(e) => return error_response(&e, &token, "upload"),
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
    Query(query): Query<PwdQuery>,
    mut multipart: Multipart,
) -> Response {
    // 1. 校验 token + 密码
    let pwd = query.pwd.as_deref();
    let record = match state.manager.validate_with_password(&token, pwd) {
        Ok(r) => r,
        Err(e) => return error_response(&e, &token, "upload"),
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

/// 目录下载（流式输出 HTML 文件列表，避免全量加载到内存）
async fn serve_dir(path: &std::path::Path, label: &str, token: &str) -> Response {
    let dir_name = path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| label.to_string());

    // 流式构建 HTML：先写头部，再逐文件写入表格行，避免 OOM
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(16);

    let base = path.to_path_buf();
    let dir_name_for_html = dir_name.clone();
    let token_owned = token.to_string();
    tokio::spawn(async move {
        let mut writer = StreamWriter::new(tx);

        // HTML 头部（深色主题，与上传表单风格一致）
        let header = format!(
            r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{name} - AutoSync 目录分享</title>
<style>
* {{ box-sizing: border-box; margin: 0; padding: 0; }}
body {{ font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; background: #0f1117; color: #e4e6eb; min-height: 100vh; padding: 20px; }}
.container {{ max-width: 800px; margin: 0 auto; }}
.card {{ background: #1a1d27; border: 1px solid #2a2f3d; border-radius: 12px; padding: 32px; box-shadow: 0 8px 32px rgba(0,0,0,0.4); }}
h1 {{ font-size: 20px; margin-bottom: 8px; color: #fff; }}
.subtitle {{ color: #8b92a5; font-size: 13px; margin-bottom: 24px; }}
table {{ width: 100%; border-collapse: collapse; }}
th {{ text-align: left; padding: 10px 12px; font-size: 12px; color: #8b92a5; border-bottom: 1px solid #2a2f3d; font-weight: 600; text-transform: uppercase; }}
td {{ padding: 10px 12px; font-size: 13px; border-bottom: 1px solid #2a2f3d; }}
td.path {{ color: #e4e6eb; word-break: break-all; }}
td.size {{ color: #8b92a5; text-align: right; white-space: nowrap; }}
a.dl {{ color: #4a9eff; text-decoration: none; }}
a.dl:hover {{ text-decoration: underline; }}
.zip-btn {{ display: inline-block; background: #4a9eff; color: #fff !important; text-decoration: none; padding: 10px 20px; border-radius: 8px; font-size: 13px; margin-bottom: 24px; }}
.zip-btn:hover {{ background: #6bb0ff; }}
.truncated {{ margin-top: 16px; padding: 12px; background: rgba(245, 158, 11, 0.1); border: 1px solid rgba(245, 158, 11, 0.3); border-radius: 8px; color: #f59e0b; font-size: 12px; }}
.empty {{ text-align: center; padding: 40px; color: #8b92a5; font-size: 14px; }}
</style>
</head>
<body>
<div class="container">
<div class="card">
<h1>📂 {name}</h1>
<div class="subtitle">目录文件清单</div>
<a href="/d/{token}?zip=1" class="zip-btn">📦 下载全部 (ZIP)</a>
<table>
<thead><tr><th>文件路径</th><th>大小</th></tr></thead>
<tbody>"#,
            name = escape_html(&dir_name_for_html),
            token = escape_html(&token_owned)
        );
        writer.write_all(header.as_bytes()).await;

        let mut count = 0usize;
        let mut error_occurred = false;
        if let Err(e) = collect_dir_streaming(&base, &base, 0, &mut writer, &mut count, &token_owned).await {
            crate::logger::push_log("WARN", &format!("目录遍历出错: {e}"));
            error_occurred = true;
        }

        // HTML 尾部
        writer.write_all(b"</tbody></table>").await;
        if count == 0 && !error_occurred {
            writer.write_all("<div class=\"empty\">此目录为空</div>".as_bytes()).await;
        }
        if error_occurred {
            writer
                .write_all(
                    "<div class=\"truncated\">⚠ 目录文件数过多或层级过深，列表已被截断。仅显示前 100,000 个文件。</div>".as_bytes(),
                )
                .await;
        }
        writer
            .write_all(
                format!("<div class=\"subtitle\" style=\"margin-top:16px\">共 {} 个文件</div>", count).as_bytes(),
            )
            .await;
        writer.write_all(b"</div></div></body></html>").await;
        writer.close().await;
    });

    let body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        body,
    )
        .into_response()
}

/// 目录内单文件下载（带路径穿越防护）
async fn serve_dir_file(base: &std::path::Path, rel: &str) -> Response {
    // 1. 安全校验：规范化路径，确保仍在 base 之下
    //    关键：防止 "../" 穿越和符号链接逃逸
    //    方案：先词法归一化（不要求文件存在）检测 ".." 穿越，再 canonicalize 检测 symlink
    let base_canon = match std::fs::canonicalize(base) {
        Ok(p) => p,
        Err(_) => return error_400("目录不存在"),
    };
    let target = base_canon.join(rel);
    let target_norm = normalize_path(&target);
    // 词法归一化后若逃出 base，说明含 "../" 穿越意图
    if !target_norm.starts_with(&base_canon) {
        return error_400("路径不合法");
    }
    // 2. canonicalize 解析 symlink；若不存在返回 404，若逃出 base 返回 400
    let target_canon = match std::fs::canonicalize(&target_norm) {
        Ok(p) => p,
        Err(_) => return error_404("文件不存在"),
    };
    if !target_canon.starts_with(&base_canon) {
        return error_400("路径不合法");
    }
    if !target_canon.is_file() {
        return error_400("不是文件");
    }
    // 3. 复用 serve_file 下载
    serve_file(&target_canon, "").await
}

/// 词法归一化路径：消除 "." 和 ".." 组件（不要求文件存在，不解析 symlink）
fn normalize_path(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::{Component, PathBuf};
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                // 仅当末尾是普通组件时才 pop，否则保留 ".." 以便后续判断逃逸
                match result.components().next_back() {
                    Some(Component::Normal(_)) => {
                        result.pop();
                    }
                    Some(Component::RootDir) => {}
                    _ => {
                        result.push("..");
                    }
                }
            }
            c => result.push(c.as_os_str()),
        }
    }
    result
}

/// 目录打包 ZIP 流式下载
async fn serve_dir_zip(path: &std::path::Path, label: &str) -> Response {
    let dir_name = path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| label.to_string());

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(16);
    let base = path.to_path_buf();

    tokio::task::spawn_blocking(move || {
        // zip crate 的 ZipWriter 需要 Write + Seek；ChannelWriter 无法 Seek，
        // 因此先在内存中用 Cursor<Vec<u8>> 完成打包（支持 Seek），再分块流式发送。
        // spawn_blocking 保证同步 IO 不阻塞 async runtime。
        let cursor = std::io::Cursor::new(Vec::<u8>::new());
        let mut zip = zip::ZipWriter::new(cursor);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);

        let mut count = 0usize;

        fn add_dir_to_zip(
            base: &std::path::Path,
            dir: &std::path::Path,
            zip: &mut zip::ZipWriter<std::io::Cursor<Vec<u8>>>,
            options: &zip::write::SimpleFileOptions,
            count: &mut usize,
            depth: usize,
        ) -> std::io::Result<()> {
            if depth > MAX_DIR_DEPTH {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("目录深度超过上限 {}", MAX_DIR_DEPTH),
                ));
            }
            for entry in std::fs::read_dir(dir)? {
                let entry = entry?;
                let path = entry.path();
                let ft = entry.file_type()?;
                if ft.is_symlink() {
                    continue;
                }
                if ft.is_dir() {
                    add_dir_to_zip(base, &path, zip, options, count, depth + 1)?;
                } else if ft.is_file() {
                    if *count >= MAX_DIR_FILES {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::Other,
                            format!("文件数超过上限 {}", MAX_DIR_FILES),
                        ));
                    }
                    let rel = path.strip_prefix(base).map_err(|e| {
                        std::io::Error::new(std::io::ErrorKind::Other, e.to_string())
                    })?;
                    let rel_str = rel.to_string_lossy().replace('\\', "/");
                    zip.start_file(&rel_str, *options).map_err(|e| {
                        std::io::Error::new(std::io::ErrorKind::Other, e.to_string())
                    })?;
                    let mut f = std::fs::File::open(&path)?;
                    std::io::copy(&mut f, zip)?;
                    *count += 1;
                }
            }
            Ok(())
        }

        let mut had_error = false;
        if let Err(e) = add_dir_to_zip(&base, &base, &mut zip, &options, &mut count, 0) {
            crate::logger::push_log("WARN", &format!("ZIP 打包出错: {e}"));
            had_error = true;
        }
        // finish() 返回内部 Cursor<Vec<u8>>；仅在没有错误时发送数据
        match zip.finish() {
            Ok(cursor) => {
                if !had_error {
                    let data = cursor.into_inner();
                    // 分块流式发送，避免一次性发送超大 Vec
                    let chunk_size = 64 * 1024;
                    for chunk in data.chunks(chunk_size) {
                        if tx.blocking_send(Ok(chunk.to_vec())).is_err() {
                            // 客户端已断开
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                crate::logger::push_log("WARN", &format!("ZIP finish 出错: {e}"));
            }
        }
        // tx drop 自动关闭流
    });

    let body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
    let disposition = format!("attachment; filename*=UTF-8''{}.zip", url_encode(&dir_name));

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zip"),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&disposition).unwrap(),
    );

    (StatusCode::OK, headers, body).into_response()
}

/// 400 错误响应
fn error_400(msg: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Html(templates::error_page(400, msg)),
    )
        .into_response()
}

/// 404 错误响应
fn error_404(msg: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Html(templates::error_page(404, msg)),
    )
        .into_response()
}

/// 流式写入器（包装 channel sender）
struct StreamWriter {
    tx: tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>,
}

impl StreamWriter {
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

/// 递归收集目录文件，流式写入 HTML 表格行（不跟随 symlink，有深度和数量限制）
async fn collect_dir_streaming(
    base: &std::path::Path,
    dir: &std::path::Path,
    depth: usize,
    writer: &mut StreamWriter,
    count: &mut usize,
    token: &str,
) -> std::io::Result<()> {
    if depth > MAX_DIR_DEPTH {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!("目录深度超过上限 {}", MAX_DIR_DEPTH),
        ));
    }

    let mut reader = tokio::fs::read_dir(dir).await?;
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
            Box::pin(collect_dir_streaming(base, &path, depth + 1, writer, count, token)).await?;
        } else if file_type.is_file() {
            if let Ok(meta) = entry.metadata().await {
                if let Ok(rel) = path.strip_prefix(base) {
                    let rel_str = rel.to_string_lossy();
                    let size_str = format_file_size(meta.len());
                    let row = format!(
                        "<tr><td class=\"path\"><a class=\"dl\" href=\"/d/{token}?file={file}\">{path}</a></td><td class=\"size\">{size}</td></tr>",
                        token = escape_html(token),
                        file = url_encode(&rel_str),
                        path = escape_html(&rel_str),
                        size = size_str,
                    );
                    writer.write_all(row.as_bytes()).await;
                    *count += 1;
                }
            }
        }
    }
    Ok(())
}

/// HTML 字符串转义（防 XSS）
fn escape_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            c => out.push(c),
        }
    }
    out
}

/// 格式化文件大小为人类可读字符串
fn format_file_size(b: u64) -> String {
    if b < 1024 {
        format!("{} B", b)
    } else if b < 1048576 {
        format!("{:.1} KB", b as f64 / 1024.0)
    } else if b < 1073741824 {
        format!("{:.1} MB", b as f64 / 1048576.0)
    } else {
        format!("{:.2} GB", b as f64 / 1073741824.0)
    }
}

/// 错误响应
/// `kind` = "download" 或 "upload"，决定密码输入页提交后跳转的路径前缀
fn error_response(e: &ShareError, token: &str, kind: &str) -> Response {
    // 密码相关错误：返回密码输入页（200，而非错误页）
    match e {
        ShareError::PasswordRequired(_) => {
            let html = templates::password_input_page(token, kind);
            return (StatusCode::OK, Html(html)).into_response();
        }
        ShareError::PasswordIncorrect(_) => {
            let html = templates::password_input_page(token, kind);
            return (StatusCode::UNAUTHORIZED, Html(html)).into_response();
        }
        _ => {}
    }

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
