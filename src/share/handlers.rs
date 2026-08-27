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
use chrono::{DateTime, Local};
use futures_util::stream;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufWriter};
use tokio::time::{timeout, Duration};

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
    pub dir: Option<String>,
    pub q: Option<String>,
    pub sort: Option<String>,
    pub zip: Option<String>,
}
/// 目录递归最大深度（防 symlink 循环和深层嵌套栈溢出）
const MAX_DIR_DEPTH: usize = 32;
/// 目录文件数上限（防百万文件 OOM）
const MAX_DIR_FILES: usize = 100_000;
/// ZIP 打包总字节上限（2 GiB），防止内存中全量打包大目录导致 OOM（S4）
const MAX_ZIP_TOTAL_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// 上传错误消息列表上限（防 OOM）
const MAX_UPLOAD_ERRORS: usize = 1000;
/// 上传处理整体超时（秒），防止慢速/恶意客户端无限期占用连接
const MAX_UPLOAD_TIMEOUT_SECS: u64 = 300;

/// 共享状态：ShareManager + 配置
#[derive(Clone)]
pub struct AppState {
    pub manager: Arc<ShareManager>,
    /// 下载统计管理器
    pub stats: Arc<super::store::StatsManager>,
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

/// 分享元数据 API（供前端倒计时用）
pub async fn meta_handler(
    State(state): State<Arc<AppState>>,
    Path(token): Path<String>,
) -> Response {
    let record = match state.manager.get(&token) {
        Some(r) => r,
        None => {
            return (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"error":"not_found"}"#.to_string(),
            )
                .into_response();
        }
    };
    let expires_str = record.expires_at.map(|dt| dt.to_rfc3339());
    let hash = match &record.kind {
        super::store::ShareKind::File { hash, .. } => hash.clone(),
        _ => String::new(),
    };
    let body = templates::share_meta_json(
        &record.token,
        expires_str.as_deref(),
        record.max_downloads,
        record.download_count,
        &hash,
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// 分享统计 API
pub async fn stats_handler(
    State(state): State<Arc<AppState>>,
) -> Response {
    let stats = state.stats.get_stats();
    let top: Vec<serde_json::Value> = stats
        .top_shares
        .iter()
        .map(|(token, label, count)| {
            serde_json::json!({
                "token": token,
                "label": label,
                "count": count,
            })
        })
        .collect();
    let trend: Vec<serde_json::Value> = stats
        .daily_trend
        .iter()
        .map(|(day, count)| {
            serde_json::json!({
                "date": day,
                "count": count,
            })
        })
        .collect();
    let body = serde_json::json!({
        "totalDownloads": stats.total_downloads,
        "totalBytes": stats.total_bytes,
        "todayDownloads": stats.today_downloads,
        "todayBytes": stats.today_bytes,
        "topShares": top,
        "dailyTrend": trend,
    });
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

/// 下载文件/目录
pub async fn download_handler(
    State(state): State<Arc<AppState>>,
    Path(token): Path<String>,
    Query(query): Query<DirQuery>,
    headers: HeaderMap,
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
        ShareKind::File { path, hash, .. } => serve_file(path, &record.label, headers, hash).await,
        ShareKind::Dir { path, .. } => {
            if query.zip.is_some() {
                if let Some(rel_dir) = &query.dir {
                    match resolve_dir_path(path, rel_dir) {
                        Ok(target_dir) => serve_dir_zip(&target_dir, &record.label).await,
                        Err((status, message)) => {
                            (status, Html(templates::error_page(status.as_u16(), &message)))
                                .into_response()
                        }
                    }
                } else {
                    serve_dir_zip(path, &record.label).await
                }
            } else if let Some(rel) = &query.file {
                serve_dir_file(path, rel).await
            } else {
                serve_dir(
                    path,
                    &record.label,
                    &token,
                    query.dir.as_deref(),
                    query.q.as_deref(),
                    query.sort.as_deref(),
                )
                .await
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
    } else if status.is_success() {
        // 下载成功，记录统计事件
        let size = match &record.kind {
            ShareKind::File { size, .. } => *size,
            ShareKind::Dir { total_size, .. } => *total_size,
            _ => 0,
        };
        state.stats.record_download(&token, &record.label, size);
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
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Response {
    // S5: CSRF 防护--校验 Origin/Referer，拒绝跨站 POST。
    // 浏览器驱动的跨站表单提交会携带攻击者站点的 Origin，与本机不同。
    // 无 Origin/Referer 的请求（curl 等）不视为浏览器发起，放行。
    if let Some(deny_msg) = check_csrf_origin(&headers) {
        return (
            StatusCode::FORBIDDEN,
            Html(templates::error_page(403, &deny_msg)),
        )
            .into_response();
    }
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

    // 2-4. 整体上传处理（带超时保护，防止慢速/恶意客户端无限期占用连接）
    let upload_result = timeout(
        Duration::from_secs(MAX_UPLOAD_TIMEOUT_SECS),
        async move {
            // 2. 确保目标目录存在
            if let Err(e) = tokio::fs::create_dir_all(&dir).await {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Html(templates::error_page(500, &format!("创建目录失败: {e}"))),
                )
                    .into_response();
            }

            // 3. 记录当前可用磁盘空间，后续按实际写入字节递减检查。
            // 避免把"配置的总上传上限"误当成"本次请求实际需求"。
            let mut remaining_disk = available_space(&dir).ok();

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
                    drain_multipart_fields(&mut multipart).await;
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
                        drain_field_chunks(&mut field).await;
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
                // 用 BufWriter 合并多次小写入，减少系统调用；成功时再 flush + fsync 保证持久性
                let mut file = match tokio::fs::File::create(&dest).await {
                    Ok(f) => Some(BufWriter::with_capacity(256 * 1024, f)),
                    Err(e) => {
                        if errors.len() < MAX_UPLOAD_ERRORS {
                            errors.push(format!("创建文件 '{safe_name}' 失败: {e}"));
                        }
                        drain_field_chunks(&mut field).await;
                        continue;
                    }
                };

                let mut file_size = 0u64;
                let mut need_cleanup = false;

                loop {
                    match field.chunk().await {
                        Ok(Some(chunk)) => {
                            file_size += chunk.len() as u64;
                            // 单文件大小检查
                            if file_size > state.max_upload_size {
                                need_cleanup = true;
                                if errors.len() < MAX_UPLOAD_ERRORS {
                                    errors.push(format!(
                                        "文件 '{safe_name}' 超过单文件大小限制 ({} bytes)",
                                        state.max_upload_size
                                    ));
                                }
                                drain_field_chunks(&mut field).await;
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
                                drain_field_chunks(&mut field).await;
                                break;
                            }
                            if let Some(ref mut remain) = remaining_disk {
                                let chunk_len = chunk.len() as u64;
                                if *remain < chunk_len {
                                    need_cleanup = true;
                                    if errors.len() < MAX_UPLOAD_ERRORS {
                                        errors.push(format!("磁盘空间不足，无法写入 '{safe_name}'"));
                                    }
                                    drain_field_chunks(&mut field).await;
                                    break;
                                }
                            }
                            if let Some(ref mut f) = file {
                                if let Err(e) = f.write_all(&chunk).await {
                                    need_cleanup = true;
                                    if errors.len() < MAX_UPLOAD_ERRORS {
                                        errors.push(format!("写入 '{safe_name}' 失败: {e}"));
                                    }
                                    break;
                                }
                                if let Some(ref mut remain) = remaining_disk {
                                    *remain = remain.saturating_sub(chunk.len() as u64);
                                }
                            }
                        }
                        Ok(None) => {
                            // 正常结束：仅在无清理标记时视为成功
                            file_ok = !need_cleanup;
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

                // 关闭文件句柄：先 flush 缓冲区，再对底层 File 做 fsync 保证持久性
                if file_ok {
                    if let Some(mut bw) = file.take() {
                        let _ = bw.flush().await;
                        let _ = bw.get_mut().sync_all().await;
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
                crate::logger::push_log("WARN", &format!("分享上传失败: {}", errors.join("; ")));
                return (
                    StatusCode::BAD_REQUEST,
                    Html(templates::error_page(400, &errors.join("; "))),
                )
                    .into_response();
            }

            let html = templates::upload_success_page(file_count, total_bytes);
            (StatusCode::OK, Html(html)).into_response()
        },
    )
    .await;

    match upload_result {
        Ok(response) => response,
        Err(_elapsed) => {
            crate::logger::push_log("WARN", "分享上传超时，连接被关闭");
            (
                StatusCode::REQUEST_TIMEOUT,
                Html(templates::error_page(408, "上传超时，请重试")),
            )
                .into_response()
        }
    }
}

/// 文件下载（流式，支持 HTTP Range 断点续传）
async fn serve_file(path: &std::path::Path, label: &str, req_headers: HeaderMap, hash: &str) -> Response {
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

    // 解析 Range 头，支持 `bytes=START-` 与 `bytes=START-END` 两种形式。
    let range = req_headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_byte_range);

    let (status, content_length, content_range) = match range {
        Some((start, end)) if start < file_size => {
            let end = end.unwrap_or(file_size - 1).min(file_size - 1);
            // 防御：start > end（如 bytes=100-50）会导致 end-start+1 下溢
            if end < start {
                return (
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    [(
                        header::CONTENT_RANGE,
                        HeaderValue::from_str(&format!("bytes */{file_size}"))
                            .unwrap_or_else(|_| HeaderValue::from_static("bytes */0")),
                    )],
                    Html(templates::error_page(416, "请求的范围无法满足")),
                )
                    .into_response();
            }
            (
                StatusCode::PARTIAL_CONTENT,
                end - start + 1,
                Some(format!("bytes {start}-{end}/{file_size}")),
            )
        }
        // 范围非法（起始越界等）：返回 416，让客户端重新请求
        Some(_) => {
            return (
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(
                    header::CONTENT_RANGE,
                    HeaderValue::from_str(&format!("bytes */{file_size}"))
                        .unwrap_or_else(|_| HeaderValue::from_static("bytes */0")),
                )],
                Html(templates::error_page(416, "请求的范围无法满足")),
            )
            .into_response();
        }
        None => (StatusCode::OK, file_size, None),
    };

    // 定位到起始偏移（无 Range 时 start=0，seek 为 no-op 但统一处理）
    let start = range.map(|(s, _)| s).unwrap_or(0);
    let mut file = file;
    if start > 0 {
        if let Err(e) = file.seek(std::io::SeekFrom::Start(start)).await {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Html(templates::error_page(500, &format!("定位文件偏移失败: {e}"))),
            )
            .into_response();
        }
    }

    // 流式响应：用 futures_util::stream 异步生成 chunk，最多发送 content_length 字节
    let body = Body::from_stream(stream::unfold((file, content_length), |(mut file, remaining)| async move {
        if remaining == 0 {
            return None;
        }
        let to_read = remaining.min(DOWNLOAD_CHUNK_SIZE as u64) as usize;
        let mut buf = vec![0u8; to_read];
        match file.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((
                    Ok::<Vec<u8>, std::io::Error>(buf),
                    (file, remaining - n as u64),
                ))
            }
            Err(e) => Some((Err(e), (file, 0))),
        }
    }));

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        // M4: from_str 可能因 filename 含非法字节失败，降级为不含文件名的安全值
        HeaderValue::from_str(&disposition).unwrap_or_else(|_| HeaderValue::from_static("attachment")),
    );
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&content_length.to_string())
            .unwrap_or_else(|_| HeaderValue::from_static("0")),
    );
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if !hash.is_empty() {
        if let Ok(v) = HeaderValue::from_str(hash) {
            headers.insert("x-content-hash", v);
        }
    }
    if let Some(cr) = content_range {
        if let Ok(v) = HeaderValue::from_str(&cr) {
            headers.insert(header::CONTENT_RANGE, v);
        }
    }

    (status, headers, body).into_response()
}

/// 解析 `bytes=START-END` / `bytes=START-` 形式的范围头。
/// 返回 `(start, Option<end>)`；格式非法或含多段（不支持）返回 None。
fn parse_byte_range(value: &str) -> Option<(u64, Option<u64>)> {
    let rest = value.trim().strip_prefix("bytes=")?;
    // 仅支持单段
    if rest.contains(',') {
        return None;
    }
    let (a, b) = rest.split_once('-')?;
    let start = if a.is_empty() {
        0
    } else {
        a.trim().parse::<u64>().ok()?
    };
    let end = if b.is_empty() {
        None
    } else {
        Some(b.trim().parse::<u64>().ok()?)
    };
    // `bytes=-N`（后缀范围）暂不支持，要求明确起始
    if a.is_empty() {
        return None;
    }
    Some((start, end))
}

/// 目录下载（网盘式当前层级浏览）
async fn serve_dir(
    path: &std::path::Path,
    label: &str,
    token: &str,
    rel_dir: Option<&str>,
    search: Option<&str>,
    sort: Option<&str>,
) -> Response {
    let base = tokio::fs::canonicalize(path)
        .await
        .unwrap_or_else(|_| path.to_path_buf());
    let current_dir = match rel_dir {
        Some(rel) => match resolve_dir_path(path, rel) {
            Ok(target_dir) => target_dir,
            Err((status, message)) => {
                return (status, Html(templates::error_page(status.as_u16(), &message)))
                    .into_response();
            }
        },
        None => base.clone(),
    };

    let current_rel = current_dir
        .strip_prefix(&base)
        .ok()
        .map(|p| p.to_string_lossy().replace('\\', "/"))
        .unwrap_or_default();
    let dir_name = if current_rel.is_empty() {
        label.to_string()
    } else {
        current_dir
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| label.to_string())
    };

    // 流式构建 HTML：先写头部，再逐项写入当前目录内容
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(16);

    let current_dir_for_html = current_dir.clone();
    let current_rel_for_html = current_rel.clone();
    let dir_name_for_html = dir_name.clone();
    let token_owned = token.to_string();
    let sort_kind = DirSort::from_query(sort);
    let search_query = search.unwrap_or("").trim().to_string();
    tokio::spawn(async move {
        let mut writer = StreamWriter::new(tx);

        let zip_link = build_dir_view_url(
            &token_owned,
            if current_rel_for_html.is_empty() {
                None
            } else {
                Some(current_rel_for_html.as_str())
            },
            if search_query.is_empty() {
                None
            } else {
                Some(search_query.as_str())
            },
            Some(sort_kind),
            true,
        );
        let breadcrumb = build_breadcrumb_html(&token_owned, &current_rel_for_html);
        let parent_link = build_parent_link_html(
            &token_owned,
            &current_rel_for_html,
            if search_query.is_empty() {
                None
            } else {
                Some(search_query.as_str())
            },
            sort_kind,
        );
        let sort_bar = build_sort_bar_html(
            &token_owned,
            &current_rel_for_html,
            if search_query.is_empty() {
                None
            } else {
                Some(search_query.as_str())
            },
            sort_kind,
        );
        let search_bar = build_search_bar_html(
            &token_owned,
            &current_rel_for_html,
            if search_query.is_empty() {
                None
            } else {
                Some(search_query.as_str())
            },
            sort_kind,
        );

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
.subtitle {{ color: #8b92a5; font-size: 13px; margin-bottom: 18px; }}
.toolbar {{ display: flex; align-items: center; justify-content: space-between; gap: 12px; margin-bottom: 24px; flex-wrap: wrap; }}
.toolbar-left {{ display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }}
.breadcrumb {{ display: flex; align-items: center; gap: 8px; flex-wrap: wrap; color: #8b92a5; font-size: 13px; }}
.breadcrumb a {{ color: #8b92a5; text-decoration: none; }}
.breadcrumb a:hover {{ color: #fff; }}
.breadcrumb-sep {{ color: #4b5563; }}
.back-btn {{ display: inline-block; color: #e4e6eb; text-decoration: none; padding: 9px 14px; border: 1px solid #2a2f3d; border-radius: 8px; font-size: 13px; }}
.back-btn:hover {{ border-color: #4a9eff; color: #fff; }}
.zip-btn {{ display: inline-block; background: #4a9eff; color: #fff !important; text-decoration: none; padding: 10px 20px; border-radius: 8px; font-size: 13px; }}
.zip-btn:hover {{ background: #6bb0ff; }}
.dir-summary {{ display: flex; align-items: center; gap: 10px; flex-wrap: wrap; color: #c7cedb; font-size: 13px; margin-bottom: 14px; }}
.sort-bar {{ display: flex; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 18px; }}
.sort-label {{ color: #8b92a5; font-size: 12px; }}
.sort-link {{ color: #8b92a5; text-decoration: none; font-size: 12px; padding: 6px 10px; border: 1px solid #2a2f3d; border-radius: 999px; }}
.sort-link:hover {{ color: #fff; border-color: #4a9eff; }}
.sort-link.active {{ color: #fff; background: #1d4ed8; border-color: #2563eb; }}
.search-bar {{ display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 16px; }}
.search-form {{ display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }}
.search-input {{ min-width: 240px; background: #0f1117; color: #fff; border: 1px solid #2a2f3d; border-radius: 8px; padding: 10px 12px; }}
.search-input:focus {{ outline: none; border-color: #4a9eff; }}
.search-btn, .search-clear {{ text-decoration: none; font-size: 12px; padding: 9px 12px; border-radius: 8px; border: 1px solid #2a2f3d; color: #c7cedb; background: #141822; }}
.search-btn:hover, .search-clear:hover {{ color: #fff; border-color: #4a9eff; }}
.table-header {{ display: grid; grid-template-columns: minmax(0, 1.8fr) 160px 120px 140px; gap: 12px; padding: 10px 14px; margin-bottom: 10px; color: #8b92a5; font-size: 12px; border-bottom: 1px solid #2a2f3d; }}
.truncated {{ margin-top: 16px; padding: 12px; background: rgba(245, 158, 11, 0.1); border: 1px solid rgba(245, 158, 11, 0.3); border-radius: 8px; color: #f59e0b; font-size: 12px; }}
.empty {{ text-align: center; padding: 40px; color: #8b92a5; font-size: 14px; }}
.listing {{ display: flex; flex-direction: column; gap: 10px; }}
.entry-row {{ display: flex; align-items: center; justify-content: space-between; gap: 12px; padding: 12px 14px; border: 1px solid #2a2f3d; border-radius: 10px; background: #10141d; }}
.entry-main {{ display: flex; align-items: center; gap: 10px; min-width: 0; }}
.entry-icon {{ font-size: 16px; color: #8b92a5; }}
.entry-title {{ color: #4a9eff; text-decoration: none; min-width: 0; overflow-wrap: anywhere; font-size: 14px; font-weight: 500; }}
.entry-meta {{ color: #8b92a5; font-size: 12px; margin-top: 3px; }}
.entry-title.folder {{ color: #fff; }}
.entry-title.folder:hover {{ color: #6bb0ff; }}
.entry-title.file:hover {{ text-decoration: underline; }}
.entry-actions {{ display: flex; align-items: center; gap: 8px; flex-wrap: wrap; justify-content: flex-end; }}
.entry-action {{ color: #8b92a5; text-decoration: none; font-size: 12px; padding: 6px 10px; border: 1px solid #2a2f3d; border-radius: 8px; }}
.entry-action:hover {{ color: #fff; border-color: #4a9eff; }}
.entry-action.primary {{ color: #fff; background: #4a9eff; border-color: #4a9eff; }}
.entry-action.primary:hover {{ background: #6bb0ff; border-color: #6bb0ff; }}
.size {{ color: #8b92a5; text-align: right; white-space: nowrap; font-size: 12px; }}
</style>
<script>
async function loadCountdown(token) {{
  try {{
    const resp = await fetch('/meta/' + token);
    if (!resp.ok) return;
    const meta = await resp.json();
    const banner = document.getElementById('countdown-banner');
    if (!banner) return;

    function update() {{
      let parts = [];
      if (meta.expiresAt) {{
        const diff = new Date(meta.expiresAt) - new Date();
        if (diff <= 0) {{
          banner.innerHTML = '<span style="color:#ef4444">⚠ 此分享已过期</span>';
          banner.style.display = 'block';
          return;
        }}
        const h = Math.floor(diff / 3600000);
        const m = Math.floor((diff % 3600000) / 60000);
        const s = Math.floor((diff % 60000) / 1000);
        parts.push('剩余 ' + (h > 0 ? h + '时' : '') + m + '分' + s + '秒');
      }}
      if (meta.maxDownloads !== null) {{
        const left = meta.maxDownloads - meta.downloadCount;
        if (left <= 0) {{
          banner.innerHTML = '<span style="color:#ef4444">⚠ 下载次数已用尽</span>';
          banner.style.display = 'block';
          return;
        }}
        parts.push('剩余 ' + left + ' 次下载');
      }}
      if (parts.length > 0) {{
        banner.innerHTML = '⏱ ' + parts.join(' · ');
        banner.style.display = 'block';
      }}
    }}
    update();
    if (meta.expiresAt) setInterval(update, 1000);
  }} catch(e) {{}}
}}
</script>
</head>
<body>
<div id="countdown-banner" style="display:none;text-align:center;padding:10px;margin-bottom:16px;background:#1a1d27;border:1px solid #2a2f3d;border-radius:8px;color:#c7cedb;font-size:13px;"></div>
<div class="container">
<script>loadCountdown("{token}");</script>
<div class="card">
<h1>📂 {name}</h1>
<div class="subtitle">像网盘一样按当前层级浏览与下载</div>
<div class="toolbar">
<div class="toolbar-left">{parent_link}<div class="breadcrumb">{breadcrumb}</div></div>
<a href="{zip_link}" class="zip-btn">📦 下载当前目录 (ZIP)</a>
</div>
{sort_bar}
{search_bar}
<div class="table-header"><span>名称</span><span>修改时间</span><span>大小</span><span>操作</span></div>
<div class="listing">"#,
            name = escape_html(&dir_name_for_html),
            parent_link = parent_link,
            breadcrumb = breadcrumb,
            zip_link = zip_link,
            sort_bar = sort_bar,
            search_bar = search_bar,
            token = token_owned,
        );
        writer.write_all(header.as_bytes()).await;

        let mut error_occurred = false;
        let mut has_entries = false;
        let mut stats = DirListingStats::default();
        match render_dir_listing_streaming(
            &base,
            &current_dir_for_html,
            DirListingContext {
                current_rel: &current_rel_for_html,
                token: &token_owned,
                search: if search_query.is_empty() {
                    None
                } else {
                    Some(search_query.as_str())
                },
                sort: sort_kind,
            },
            &mut writer,
            &mut stats,
        )
        .await {
            Ok(wrote) => has_entries = wrote,
            Err(e) => {
                crate::logger::push_log("WARN", &format!("目录遍历出错: {e}"));
                error_occurred = true;
            }
        }

        // HTML 尾部
        let summary = format!(
            "<div class=\"dir-summary\"><strong>当前目录</strong><span>{} 个文件夹</span><span>{} 个文件</span><span>{}</span></div>",
            stats.dir_count,
            stats.file_count,
            format_file_size(stats.visible_file_size),
        );
        writer.write_all(summary.as_bytes()).await;
        writer.write_all(b"</div>").await;
        if !has_entries && !error_occurred {
            let empty_message = if search_query.is_empty() {
                "此目录为空"
            } else {
                "没有找到匹配项"
            };
            writer
                .write_all(format!("<div class=\"empty\">{}</div>", empty_message).as_bytes())
                .await;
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
                format!(
                    "<div class=\"subtitle\" style=\"margin-top:16px\">共 {} 个文件</div>",
                    stats.file_count
                )
                .as_bytes(),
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
    // 3. 复用 serve_file 下载（目录内文件暂不支持 Range，传空头）
    serve_file(&target_canon, "", HeaderMap::new(), "").await
}

/// 目录内导航（带路径穿越防护）
fn resolve_dir_path(
    base: &std::path::Path,
    rel: &str,
) -> std::result::Result<std::path::PathBuf, (StatusCode, String)> {
    let base_canon = match std::fs::canonicalize(base) {
        Ok(p) => p,
        Err(_) => return Err((StatusCode::BAD_REQUEST, "目录不存在".to_string())),
    };
    let target = base_canon.join(rel);
    let target_norm = normalize_path(&target);
    if !target_norm.starts_with(&base_canon) {
        return Err((StatusCode::BAD_REQUEST, "路径不合法".to_string()));
    }
    let target_canon = match std::fs::canonicalize(&target_norm) {
        Ok(p) => p,
        Err(_) => return Err((StatusCode::NOT_FOUND, "目录不存在".to_string())),
    };
    if !target_canon.starts_with(&base_canon) {
        return Err((StatusCode::BAD_REQUEST, "路径不合法".to_string()));
    }
    if !target_canon.is_dir() {
        return Err((StatusCode::BAD_REQUEST, "不是目录".to_string()));
    }
    Ok(target_canon)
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
///
/// 先通过 oneshot 获取打包结果，若失败则返回错误页面（而非静默返回空响应），
/// 成功后通过 mpsc 分块流式发送 ZIP 数据。
/// 打包 ZIP 用的临时文件包装：Drop 时自动删除，避免残留占用磁盘。
struct ZipTempFile {
    file: tokio::fs::File,
    path: std::path::PathBuf,
}

impl Drop for ZipTempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// ZIP 临时文件名序号（进程内唯一），避免并发请求互相覆盖
static ZIP_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

async fn serve_dir_zip(path: &std::path::Path, label: &str) -> Response {
    let dir_name = path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| label.to_string());

    // 打包到临时文件（ZipWriter 需要 Write + Seek，临时文件满足），
    // 再分块流式发送：内存占用 O(1)，不再受 MAX_ZIP_TOTAL_BYTES 内存上限约束。
    let base = path.to_path_buf();

    // 在阻塞线程打包到临时文件，spawn_blocking 保证同步 IO 不阻塞 async runtime。
    // 临时文件路径在闭包内生成并返回，便于外部流式读取与自动清理。
    let pack = tokio::task::spawn_blocking(move || -> std::io::Result<std::path::PathBuf> {
        let tmp_path = std::env::temp_dir().join(format!(
            "autosync_zip_{}_{}.zip",
            std::process::id(),
            ZIP_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        ));
        let file = std::fs::File::create(&tmp_path)?;
        let mut zip = zip::ZipWriter::new(file);
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);

        let mut count = 0usize;
        let mut total_bytes: u64 = 0;

        fn add_dir_to_zip(
            base: &std::path::Path,
            dir: &std::path::Path,
            zip: &mut zip::ZipWriter<std::fs::File>,
            options: &zip::write::SimpleFileOptions,
            count: &mut usize,
            total_bytes: &mut u64,
            depth: usize,
        ) -> std::io::Result<()> {
            if depth > MAX_DIR_DEPTH {
                return Err(std::io::Error::other(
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
                    add_dir_to_zip(base, &path, zip, options, count, total_bytes, depth + 1)?;
                } else if ft.is_file() {
                    if *count >= MAX_DIR_FILES {
                        return Err(std::io::Error::other(
                            format!("文件数超过上限 {}", MAX_DIR_FILES),
                        ));
                    }
                    // 总字节上限检查，防止 ZIP 临时文件占满磁盘（S4，内存已改为 O(1) 流式）
                    let file_size = entry.metadata().map(|m| m.len()).unwrap_or(0);
                    if *total_bytes + file_size > MAX_ZIP_TOTAL_BYTES {
                        return Err(std::io::Error::other(format!(
                            "目录总大小超过 ZIP 打包上限 ({} MB)，请分批下载",
                            MAX_ZIP_TOTAL_BYTES / (1024 * 1024)
                        )));
                    }
                    let rel = path.strip_prefix(base).map_err(|e| {
                        std::io::Error::other(e.to_string())
                    })?;
                    let rel_str = rel.to_string_lossy().replace('\\', "/");
                    zip.start_file(&rel_str, *options).map_err(|e| {
                        std::io::Error::other(e.to_string())
                    })?;
                    let mut f = std::fs::File::open(&path)?;
                    // 用 copy 的返回值累计实际写入字节（比 metadata 更准确）
                    let written = std::io::copy(&mut f, zip)?;
                    *total_bytes += written;
                    *count += 1;
                }
            }
            Ok(())
        }

        // 文件数/总大小上限检查在 add_dir_to_zip 内完成，防止打包超大目录占满磁盘（S4）
        if let Err(e) = add_dir_to_zip(
            &base,
            &base,
            &mut zip,
            &options,
            &mut count,
            &mut total_bytes,
            0,
        ) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(std::io::Error::other(format!("ZIP 打包失败: {e}")));
        }

        // finish 将中央目录与数据刷入临时文件
        if let Err(e) = zip.finish() {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(std::io::Error::other(format!("ZIP 打包失败: {e}")));
        }
        Ok(tmp_path)
    });

    // 等待打包结果；失败返回错误页面（临时文件已在闭包内清理）
    let tmp_path = match pack.await {
        Ok(Ok(p)) => p,
        Ok(Err(e)) => {
            return (
                StatusCode::BAD_REQUEST,
                [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                Html(templates::error_page(400, &format!("ZIP 打包失败: {e}"))),
            )
            .into_response();
        }
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                Html(templates::error_page(500, "ZIP 打包任务异常")),
            )
            .into_response();
        }
    };

    // 打包成功：打开临时文件并流式发送，ZipTempFile 在响应结束后自动删除
    let file = match tokio::fs::File::open(&tmp_path).await {
        Ok(f) => f,
        Err(e) => {
            let _ = std::fs::remove_file(&tmp_path);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                Html(templates::error_page(500, &format!("打开 ZIP 临时文件失败: {e}"))),
            )
            .into_response();
        }
    };
    let zt = ZipTempFile {
        file,
        path: tmp_path,
    };

    let body = Body::from_stream(stream::unfold(zt, |mut zt| async move {
        let mut buf = vec![0u8; DOWNLOAD_CHUNK_SIZE];
        match zt.file.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok::<Vec<u8>, std::io::Error>(buf), zt))
            }
            Err(e) => Some((Err(e), zt)),
        }
    }));

    let disposition = format!("attachment; filename*=UTF-8''{}.zip", url_encode(&dir_name));

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zip"),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&disposition).unwrap_or_else(|_| HeaderValue::from_static("attachment")),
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DirSort {
    NameAsc,
    SizeDesc,
    TimeDesc,
}

impl DirSort {
    fn from_query(value: Option<&str>) -> Self {
        match value {
            Some("size_desc") => Self::SizeDesc,
            Some("time_desc") => Self::TimeDesc,
            _ => Self::NameAsc,
        }
    }

    fn key(self) -> &'static str {
        match self {
            Self::NameAsc => "name_asc",
            Self::SizeDesc => "size_desc",
            Self::TimeDesc => "time_desc",
        }
    }
}

#[derive(Default)]
struct DirListingStats {
    dir_count: usize,
    file_count: usize,
    visible_file_size: u64,
}

#[derive(Clone, Copy)]
struct DirListingContext<'a> {
    current_rel: &'a str,
    token: &'a str,
    search: Option<&'a str>,
    sort: DirSort,
}

/// 当前目录列表流式写入 HTML（不跟随 symlink）
async fn render_dir_listing_streaming(
    base: &std::path::Path,
    dir: &std::path::Path,
    context: DirListingContext<'_>,
    writer: &mut StreamWriter,
    stats: &mut DirListingStats,
) -> std::io::Result<bool> {
    struct DirEntryRow {
        path: std::path::PathBuf,
        name: String,
        is_dir: bool,
        size: u64,
        modified: Option<std::time::SystemTime>,
    }

    let mut entries = Vec::new();
    let mut reader = tokio::fs::read_dir(dir).await?;
    while let Some(entry) = reader.next_entry().await? {
        let path = entry.path();
        let file_type = entry.file_type().await?;
        // 不跟随 symlink（防 symlink 循环）
        if file_type.is_symlink() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        let metadata = entry.metadata().await.ok();
        let size = metadata.as_ref().map(|meta| meta.len()).unwrap_or(0);
        let modified = metadata.and_then(|meta| meta.modified().ok());
        entries.push(DirEntryRow {
            path,
            name,
            is_dir: file_type.is_dir(),
            size,
            modified,
        });
    }

    if let Some(search) = context.search {
        let search = search.to_lowercase();
        entries.retain(|entry| entry.name.to_lowercase().contains(&search));
    }

    entries.sort_by(|a, b| {
        a.is_dir
            .cmp(&b.is_dir)
            .reverse()
            .then_with(|| match context.sort {
                DirSort::NameAsc => a.name.to_lowercase().cmp(&b.name.to_lowercase()),
                DirSort::SizeDesc => b
                    .size
                    .cmp(&a.size)
                    .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase())),
                DirSort::TimeDesc => b
                    .modified
                    .unwrap_or(std::time::SystemTime::UNIX_EPOCH)
                    .cmp(&a.modified.unwrap_or(std::time::SystemTime::UNIX_EPOCH))
                    .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase())),
            })
    });

    let mut has_entries = false;
    for entry in entries {
        if let Ok(rel) = entry.path.strip_prefix(base) {
            let rel_str = rel.to_string_lossy();
            let row = if entry.is_dir {
                stats.dir_count += 1;
                let summary = summarize_dir_entry(&entry.path, entry.modified).await?;
                let dir_link = build_dir_view_url(
                    context.token,
                    Some(&rel_str),
                    context.search,
                    Some(context.sort),
                    false,
                );
                let zip_link = build_dir_view_url(
                    context.token,
                    Some(&rel_str),
                    context.search,
                    Some(context.sort),
                    true,
                );
                format!(
                    "<div class=\"entry-row\"><div class=\"entry-main\"><span class=\"entry-icon\">📁</span><div><a class=\"entry-title folder\" href=\"{link}\">{name}</a><div class=\"entry-meta\">{summary}</div></div></div><div class=\"size\">{modified}</div><div class=\"size\">-</div><div class=\"entry-actions\"><a class=\"entry-action\" href=\"{link}\">进入</a><a class=\"entry-action primary\" href=\"{zip_link}\">下载</a></div></div>",
                    link = dir_link,
                    zip_link = zip_link,
                    name = escape_html(&entry.name),
                    summary = summary,
                    modified = format_modified_time(entry.modified),
                )
            } else {
                if stats.file_count >= MAX_DIR_FILES {
                    return Err(std::io::Error::other(
                        format!("文件数超过上限 {}", MAX_DIR_FILES),
                    ));
                }
                stats.file_count += 1;
                stats.visible_file_size += entry.size;
                let file_link = format!(
                    "/d/{token}?file={file}",
                    token = escape_html(context.token),
                    file = url_encode(&rel_str)
                );
                let location = if context.current_rel.is_empty() {
                    "根目录".to_string()
                } else {
                    escape_html(context.current_rel)
                };
                let modified_text = format_modified_time(entry.modified);
                format!(
                    "<div class=\"entry-row\"><div class=\"entry-main\"><span class=\"entry-icon\">📄</span><div><a class=\"entry-title file\" href=\"{link}\">{name}</a><div class=\"entry-meta\">{location}</div></div></div><div class=\"size\">{modified}</div><div class=\"size\">{size}</div><div class=\"entry-actions\"><a class=\"entry-action\" href=\"{link}\">下载</a></div></div>",
                    link = file_link,
                    name = escape_html(&entry.name),
                    location = location,
                    modified = modified_text,
                    size = format_file_size(entry.size),
                )
            };
            writer.write_all(row.as_bytes()).await;
            has_entries = true;
        }
    }
    Ok(has_entries)
}

fn build_breadcrumb_html(token: &str, current_rel: &str) -> String {
    let mut parts = vec![format!(
        "<a href=\"/d/{token}\">全部文件</a>",
        token = escape_html(token)
    )];
    if current_rel.is_empty() {
        return parts.join("");
    }

    let mut accum = Vec::new();
    for segment in current_rel.split('/').filter(|segment| !segment.is_empty()) {
        accum.push(segment);
        let href = format!(
            "/d/{token}?dir={dir}",
            token = escape_html(token),
            dir = url_encode(&accum.join("/"))
        );
        parts.push(format!(
            "<span class=\"breadcrumb-sep\">/</span><a href=\"{href}\">{name}</a>",
            href = href,
            name = escape_html(segment),
        ));
    }
    parts.join("")
}

fn build_parent_link_html(
    token: &str,
    current_rel: &str,
    search: Option<&str>,
    sort: DirSort,
) -> String {
    if current_rel.is_empty() {
        return String::new();
    }
    let parent = current_rel
        .rsplit_once('/')
        .map(|(parent, _)| parent)
        .unwrap_or("");
    let href = build_dir_view_url(
        token,
        if parent.is_empty() { None } else { Some(parent) },
        search,
        Some(sort),
        false,
    );
    format!(
        "<a class=\"back-btn\" href=\"{href}\">← 返回上一级</a>",
        href = href
    )
}

fn build_sort_bar_html(
    token: &str,
    current_rel: &str,
    search: Option<&str>,
    current_sort: DirSort,
) -> String {
    let options = [
        (DirSort::NameAsc, "名称"),
        (DirSort::SizeDesc, "大小"),
        (DirSort::TimeDesc, "时间"),
    ];
    let mut html = vec!["<div class=\"sort-bar\"><span class=\"sort-label\">排序</span>".to_string()];
    for (sort, label) in options {
        let href = build_dir_view_url(
            token,
            if current_rel.is_empty() {
                None
            } else {
                Some(current_rel)
            },
            search,
            Some(sort),
            false,
        );
        let class_name = if sort == current_sort {
            "sort-link active"
        } else {
            "sort-link"
        };
        html.push(format!(
            "<a class=\"{class_name}\" href=\"{href}\">{label}</a>",
            class_name = class_name,
            href = href,
            label = label
        ));
    }
    html.push("</div>".to_string());
    html.join("")
}

fn build_search_bar_html(
    token: &str,
    current_rel: &str,
    search: Option<&str>,
    sort: DirSort,
) -> String {
    let action = format!("/d/{}", escape_html(token));
    let dir_input = if current_rel.is_empty() {
        String::new()
    } else {
        format!(
            "<input type=\"hidden\" name=\"dir\" value=\"{}\">",
            escape_html(current_rel)
        )
    };
    let clear_href = build_dir_view_url(
        token,
        if current_rel.is_empty() {
            None
        } else {
            Some(current_rel)
        },
        None,
        Some(sort),
        false,
    );
    format!(
        "<div class=\"search-bar\"><form class=\"search-form\" action=\"{action}\" method=\"get\">{dir_input}<input type=\"hidden\" name=\"sort\" value=\"{sort}\"><input class=\"search-input\" type=\"text\" name=\"q\" value=\"{value}\" placeholder=\"搜索当前目录\"><button class=\"search-btn\" type=\"submit\">搜索</button></form><a class=\"search-clear\" href=\"{clear_href}\">清空</a></div>",
        action = action,
        dir_input = dir_input,
        sort = sort.key(),
        value = escape_html(search.unwrap_or("")),
        clear_href = clear_href,
    )
}

fn build_dir_view_url(
    token: &str,
    dir: Option<&str>,
    search: Option<&str>,
    sort: Option<DirSort>,
    zip: bool,
) -> String {
    let mut params = Vec::new();
    if let Some(dir) = dir.filter(|dir| !dir.is_empty()) {
        params.push(format!("dir={}", url_encode(dir)));
    }
    if let Some(search) = search
        .map(str::trim)
        .filter(|search| !search.is_empty())
    {
        params.push(format!("q={}", url_encode(search)));
    }
    if let Some(sort) = sort.filter(|sort| *sort != DirSort::NameAsc) {
        params.push(format!("sort={}", sort.key()));
    }
    if zip {
        params.push("zip=1".to_string());
    }
    if params.is_empty() {
        format!("/d/{}", escape_html(token))
    } else {
        format!("/d/{}?{}", escape_html(token), params.join("&"))
    }
}

async fn summarize_dir_entry(
    dir: &std::path::Path,
    modified: Option<std::time::SystemTime>,
) -> std::io::Result<String> {
    async fn walk(
        dir: &std::path::Path,
        depth: usize,
        files: &mut u64,
        total_size: &mut u64,
    ) -> std::io::Result<()> {
        if depth > MAX_DIR_DEPTH {
            return Err(std::io::Error::other(format!(
                "目录深度超过上限 {}",
                MAX_DIR_DEPTH
            )));
        }
        let mut reader = tokio::fs::read_dir(dir).await?;
        while let Some(entry) = reader.next_entry().await? {
            let path = entry.path();
            let file_type = entry.file_type().await?;
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                Box::pin(walk(&path, depth + 1, files, total_size)).await?;
            } else if file_type.is_file() {
                *files += 1;
                *total_size += entry.metadata().await.map(|meta| meta.len()).unwrap_or(0);
            }
        }
        Ok(())
    }

    let mut files = 0u64;
    let mut total_size = 0u64;
    walk(dir, 0, &mut files, &mut total_size).await?;
    Ok(format!(
        "{} 个文件 · {} · 修改于 {}",
        files,
        format_file_size(total_size),
        format_modified_time(modified)
    ))
}

fn format_modified_time(modified: Option<std::time::SystemTime>) -> String {
    match modified {
        Some(value) => {
            let dt: DateTime<Local> = DateTime::<Local>::from(value);
            dt.format("%Y-%m-%d %H:%M").to_string()
        }
        None => "未知时间".to_string(),
    }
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

/// CSRF 来源校验（S5）
///
/// 检查 `Origin` 或 `Referer` 头，若存在且 host 不属于本机（localhost / 局域网 IP），
/// 则返回拒绝消息。浏览器跨站表单提交会携带攻击者站点的 Origin。
/// 无 Origin/Referer 的请求（如 curl、桌面应用）不视为浏览器发起，放行。
fn check_csrf_origin(headers: &HeaderMap) -> Option<String> {
    let origin = headers
        .get(axum::http::header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .or_else(|| {
            headers
                .get(axum::http::header::REFERER)
                .and_then(|v| v.to_str().ok())
        });

    let Some(url) = origin else {
        return None; // 无来源头，非浏览器发起，放行
    };

    let Some(origin_host) = extract_host(url) else {
        return Some("跨站请求被拒绝（来源非法）".to_string());
    };
    let Some(request_host) = headers
        .get(axum::http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .and_then(extract_host)
    else {
        return Some("跨站请求被拒绝（缺少 Host）".to_string());
    };

    if same_origin_host(&origin_host, &request_host) {
        None
    } else {
        Some(format!(
            "跨站请求被拒绝（来源: {}）",
            escape_html(&origin_host)
        ))
    }
}

fn extract_host(raw: &str) -> Option<String> {
    let host_port = raw
        .strip_prefix("http://")
        .or_else(|| raw.strip_prefix("https://"))
        .unwrap_or(raw)
        .split('/')
        .next()
        .unwrap_or("")
        .trim();
    if host_port.is_empty() {
        return None;
    }
    if let Some(stripped) = host_port.strip_prefix('[') {
        let end = stripped.find(']')?;
        return Some(stripped[..end].to_ascii_lowercase());
    }
    match host_port.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|c| c.is_ascii_digit()) => {
            Some(host.to_ascii_lowercase())
        }
        _ => Some(host_port.to_ascii_lowercase()),
    }
}

fn same_origin_host(origin_host: &str, request_host: &str) -> bool {
    canonical_host(origin_host) == canonical_host(request_host)
}

fn canonical_host(host: &str) -> String {
    match host {
        "localhost" | "127.0.0.1" | "::1" | "0.0.0.0" => "loopback".to_string(),
        _ => host.to_ascii_lowercase(),
    }
}

async fn drain_multipart_fields(multipart: &mut Multipart) {
    while let Ok(Some(mut field)) = multipart.next_field().await {
        drain_field_chunks(&mut field).await;
    }
}

async fn drain_field_chunks(field: &mut axum::extract::multipart::Field<'_>) {
    while let Ok(Some(_)) = field.chunk().await {}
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csrf_rejects_private_lan_origin() {
        let mut headers = HeaderMap::new();
        headers.insert(axum::http::header::HOST, HeaderValue::from_static("192.168.1.10"));
        headers.insert(
            axum::http::header::ORIGIN,
            HeaderValue::from_static("http://192.168.1.23:8080/upload"),
        );

        let result = check_csrf_origin(&headers);
        assert!(
            result.is_some(),
            "来自局域网其他主机的浏览器请求也应被视为跨站"
        );
    }

    #[test]
    fn csrf_allows_loopback_origin() {
        let mut headers = HeaderMap::new();
        headers.insert(axum::http::header::HOST, HeaderValue::from_static("127.0.0.1:8080"));
        headers.insert(
            axum::http::header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:8080/upload"),
        );

        let result = check_csrf_origin(&headers);
        assert!(result.is_none(), "本机回环来源应被允许");
    }
}
