// HTML 模板：上传表单、成功/失败页面
//
// 设计要点：
// - 内嵌极简 CSS，深色主题与 AutoSync 应用风格一致
// - 表单 enctype=multipart/form-data，支持多文件上传
// - 不依赖外部资源（无 CDN、无字体加载），离线可用
// - 所有动态插值均经 html_escape 转义，防止 XSS（S1）

/// HTML 转义：将 &, <, >, ", ' 转义为对应实体，防止 XSS 注入。
fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// 上传表单页面
pub fn upload_form_page(token: &str, label: &str, max_size: u64) -> String {
    let label = html_escape(label);
    let token = html_escape(token);
    let max_size_mb = max_size / 1024 / 1024;
    format!(
        r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>AutoSync 文件上传 - {label}</title>
<style>
* {{ box-sizing: border-box; margin: 0; padding: 0; }}
body {{ font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; background: #0f1117; color: #e4e6eb; min-height: 100vh; display: flex; align-items: center; justify-content: center; padding: 20px; }}
.card {{ background: #1a1d27; border: 1px solid #2a2f3d; border-radius: 12px; padding: 32px; max-width: 560px; width: 100%; box-shadow: 0 8px 32px rgba(0,0,0,0.4); }}
h1 {{ font-size: 20px; margin-bottom: 8px; color: #fff; }}
.subtitle {{ color: #8b92a5; font-size: 13px; margin-bottom: 24px; }}
.form-group {{ margin-bottom: 20px; }}
label {{ display: block; font-size: 13px; color: #8b92a5; margin-bottom: 8px; }}
.drop-zone {{ border: 2px dashed #3a4055; border-radius: 8px; padding: 32px; text-align: center; cursor: pointer; transition: all 0.2s; }}
.drop-zone:hover, .drop-zone.dragover {{ border-color: #4a9eff; background: rgba(74, 158, 255, 0.05); }}
.drop-zone-text {{ color: #8b92a5; font-size: 14px; }}
.drop-zone-icon {{ font-size: 32px; margin-bottom: 8px; }}
#file-input {{ display: none; }}
.file-list {{ margin-top: 12px; font-size: 12px; color: #8b92a5; max-height: 120px; overflow-y: auto; }}
.selection-summary {{ display: flex; align-items: center; justify-content: space-between; gap: 12px; margin-top: 12px; padding: 12px 14px; border: 1px solid #2a2f3d; border-radius: 8px; background: #141822; }}
.summary-title {{ font-size: 12px; color: #8b92a5; }}
.summary-value {{ font-size: 13px; color: #fff; font-weight: 600; margin-top: 4px; }}
.ghost-btn {{ padding: 8px 12px; background: transparent; color: #8b92a5; border: 1px solid #3a4055; border-radius: 8px; font-size: 12px; cursor: pointer; }}
.ghost-btn:hover {{ border-color: #4a9eff; color: #4a9eff; }}
.ghost-btn:disabled {{ opacity: 0.5; cursor: not-allowed; }}
.file-list {{ margin-top: 12px; font-size: 12px; color: #8b92a5; max-height: 160px; overflow-y: auto; }}
.file-item {{ padding: 8px 0; border-bottom: 1px solid #2a2f3d; display: flex; align-items: center; justify-content: space-between; gap: 10px; }}
.file-meta {{ color: #8b92a5; white-space: nowrap; }}
.empty-state {{ margin-top: 12px; padding: 14px; border: 1px dashed #2a2f3d; border-radius: 8px; color: #6b7280; font-size: 12px; text-align: center; }}
.btn {{ width: 100%; padding: 12px; background: #4a9eff; color: #fff; border: none; border-radius: 8px; font-size: 14px; font-weight: 600; cursor: pointer; transition: background 0.2s; }}
.btn:hover {{ background: #3a8eef; }}
.btn:disabled {{ background: #3a4055; cursor: not-allowed; }}
.hint {{ font-size: 11px; color: #6b7280; margin-top: 12px; text-align: center; }}
.progress {{ display: none; margin-top: 16px; }}
.progress-bar {{ height: 4px; background: #2a2f3d; border-radius: 2px; overflow: hidden; }}
.progress-fill {{ height: 100%; background: #4a9eff; width: 0%; transition: width 0.3s; }}
.tips {{ margin-top: 16px; padding: 14px; background: rgba(74, 158, 255, 0.08); border: 1px solid rgba(74, 158, 255, 0.18); border-radius: 10px; }}
.tips-title {{ font-size: 12px; color: #fff; margin-bottom: 6px; font-weight: 600; }}
.tips ul {{ padding-left: 18px; color: #8b92a5; font-size: 12px; line-height: 1.7; }}
</style>
</head>
<body>
<div class="card">
<h1>上传到 AutoSync</h1>
<div class="subtitle">收件箱: {label}</div>
<form method="POST" action="/u/{token}" enctype="multipart/form-data" id="upload-form">
<div class="form-group">
<label>选择文件（可多选）</label>
<div class="drop-zone" id="drop-zone" onclick="document.getElementById('file-input').click()">
<div class="drop-zone-icon">📁</div>
<div class="drop-zone-text">点击或拖拽文件到此处上传</div>
</div>
<input type="file" name="files" id="file-input" multiple>
<div class="selection-summary" id="selection-summary">
  <div>
    <div class="summary-title">本次上传</div>
    <div class="summary-value" id="selection-text">未选择文件</div>
  </div>
  <button type="button" class="ghost-btn" id="clear-btn" disabled>清空选择</button>
</div>
<div class="file-list" id="file-list"></div>
<div class="empty-state" id="empty-state">支持拖拽文件到页面，也可以点击上方区域选择多个文件</div>
</div>
<button type="submit" class="btn" id="submit-btn">开始上传</button>
<div class="progress" id="progress">
<div class="progress-bar"><div class="progress-fill" id="progress-fill"></div></div>
</div>
<div class="hint">单文件最大 {max_size_mb} MB · 支持多文件</div>
</form>
<div class="tips">
  <div class="tips-title">上传提示</div>
  <ul>
    <li>支持拖拽文件和多选上传</li>
    <li>上传过程中请保持当前页面打开</li>
    <li>如遇失败，可直接重新选择后再次上传</li>
  </ul>
</div>
</div>
<script>
const input = document.getElementById('file-input');
const list = document.getElementById('file-list');
const dropZone = document.getElementById('drop-zone');
const form = document.getElementById('upload-form');
const progress = document.getElementById('progress');
const progressFill = document.getElementById('progress-fill');
const submitBtn = document.getElementById('submit-btn');
const selectionText = document.getElementById('selection-text');
const emptyState = document.getElementById('empty-state');
const clearBtn = document.getElementById('clear-btn');

function updateFileList() {{
  list.innerHTML = '';
  let totalSize = 0;
  if (input.files.length === 0) {{
    selectionText.textContent = '未选择文件';
    emptyState.style.display = 'block';
    clearBtn.disabled = true;
    return;
  }}
  for (const f of input.files) {{
    totalSize += f.size;
    const item = document.createElement('div');
    item.className = 'file-item';
    item.innerHTML = '<span>' + escapeHtml(f.name) + '</span><span class="file-meta">' + formatSize(f.size) + '</span>';
    list.appendChild(item);
  }}
  selectionText.textContent = input.files.length + ' 个文件 · ' + formatSize(totalSize);
  emptyState.style.display = 'none';
  clearBtn.disabled = false;
}}

function formatSize(b) {{
  if (b < 1024) return b + ' B';
  if (b < 1048576) return (b/1024).toFixed(1) + ' KB';
  if (b < 1073741824) return (b/1048576).toFixed(1) + ' MB';
  return (b/1073741824).toFixed(2) + ' GB';
}}

function escapeHtml(text) {{
  return text
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
}}

input.addEventListener('change', updateFileList);
clearBtn.addEventListener('click', () => {{
  input.value = '';
  updateFileList();
}});

dropZone.addEventListener('dragover', e => {{ e.preventDefault(); dropZone.classList.add('dragover'); }});
dropZone.addEventListener('dragleave', () => dropZone.classList.remove('dragover'));
dropZone.addEventListener('drop', e => {{
  e.preventDefault();
  dropZone.classList.remove('dragover');
  input.files = e.dataTransfer.files;
  updateFileList();
}});

form.addEventListener('submit', e => {{
  if (input.files.length === 0) {{
    e.preventDefault();
    alert('请至少选择一个文件');
    return;
  }}
  e.preventDefault();
  submitBtn.disabled = true;
  submitBtn.textContent = '上传中...';
  progress.style.display = 'block';

  // 用 XHR 上传以获取真实进度
  const xhr = new XMLHttpRequest();
  xhr.open('POST', form.action);
  xhr.upload.onprogress = ev => {{
    if (ev.lengthComputable) {{
      const pct = Math.round(ev.loaded / ev.total * 100);
      progressFill.style.width = pct + '%';
      submitBtn.textContent = '上传中 ' + pct + '%';
    }}
  }};
  xhr.onload = () => {{
    if (xhr.status === 200) {{
      document.open();
      document.write(xhr.responseText);
      document.close();
    }} else {{
      // 显示服务端返回的错误信息（HTML 页面），而非仅静默重置按钮
      submitBtn.disabled = false;
      submitBtn.textContent = '重新上传';
      progressFill.style.background = '#ef4444';
      progressFill.style.width = '100%';
      if (xhr.responseText) {{
        document.open();
        document.write(xhr.responseText);
        document.close();
      }}
    }}
  }};
  xhr.onerror = () => {{
    submitBtn.disabled = false;
    submitBtn.textContent = '重新上传';
    progressFill.style.background = '#ef4444';
    // 网络错误时提示用户
    const errDiv = document.createElement('div');
    errDiv.style.cssText = 'margin-top:12px;padding:10px;background:rgba(239,68,68,0.1);border:1px solid rgba(239,68,68,0.3);border-radius:6px;color:#ef4444;font-size:12px;';
    errDiv.textContent = '网络错误：无法连接到服务器，请检查网络连接后重试';
    form.appendChild(errDiv);
  }};
  xhr.send(new FormData(form));
}});
updateFileList();
</script>
</body>
</html>"#
    )
}

/// 上传成功页面
pub fn upload_success_page(file_count: usize, total_bytes: u64) -> String {
    let size_str = if total_bytes < 1024 {
        format!("{} B", total_bytes)
    } else if total_bytes < 1048576 {
        format!("{:.1} KB", total_bytes as f64 / 1024.0)
    } else if total_bytes < 1073741824 {
        format!("{:.1} MB", total_bytes as f64 / 1048576.0)
    } else {
        format!("{:.2} GB", total_bytes as f64 / 1073741824.0)
    };

    format!(
        r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>上传成功</title>
<style>
* {{ box-sizing: border-box; margin: 0; padding: 0; }}
body {{ font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; background: #0f1117; color: #e4e6eb; min-height: 100vh; display: flex; align-items: center; justify-content: center; padding: 20px; }}
.card {{ background: #1a1d27; border: 1px solid #2a2f3d; border-radius: 12px; padding: 40px; max-width: 440px; width: 100%; text-align: center; box-shadow: 0 8px 32px rgba(0,0,0,0.4); }}
.icon {{ font-size: 48px; margin-bottom: 16px; color: #22c55e; }}
h1 {{ font-size: 20px; margin-bottom: 8px; color: #fff; }}
.stats {{ color: #8b92a5; font-size: 13px; margin: 16px 0 24px; }}
.btn-group {{ display: flex; gap: 12px; justify-content: center; }}
.btn {{ padding: 10px 24px; background: transparent; color: #8b92a5; border: 1px solid #3a4055; border-radius: 8px; font-size: 13px; cursor: pointer; }}
.btn:hover {{ border-color: #4a9eff; color: #4a9eff; }}
.btn-primary {{ background: #4a9eff; color: #fff; border-color: #4a9eff; }}
.btn-primary:hover {{ background: #3a8eef; border-color: #3a8eef; color: #fff; }}
</style>
</head>
<body>
<div class="card">
<div class="icon">✓</div>
<h1>上传成功</h1>
<div class="stats">共 {file_count} 个文件 · {size_str}</div>
<div class="btn-group">
<button class="btn btn-primary" onclick="history.back()">再次上传</button>
<button class="btn" onclick="window.close()">关闭</button>
</div>
</div>
</body>
</html>"#
    )
}

/// 错误页面
pub fn error_page(status: u16, message: &str) -> String {
    let message = html_escape(message);
    let title = match status {
        404 => "分享不存在",
        410 => "分享已失效",
        413 => "文件过大",
        500 => "服务器错误",
        507 => "磁盘空间不足",
        _ => "错误",
    };
    format!(
        r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{title}</title>
<style>
* {{ box-sizing: border-box; margin: 0; padding: 0; }}
body {{ font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; background: #0f1117; color: #e4e6eb; min-height: 100vh; display: flex; align-items: center; justify-content: center; padding: 20px; }}
.card {{ background: #1a1d27; border: 1px solid #2a2f3d; border-radius: 12px; padding: 40px; max-width: 440px; width: 100%; text-align: center; box-shadow: 0 8px 32px rgba(0,0,0,0.4); }}
.icon {{ font-size: 48px; margin-bottom: 16px; }}
h1 {{ font-size: 20px; margin-bottom: 8px; color: #fff; }}
.msg {{ color: #8b92a5; font-size: 13px; }}
</style>
</head>
<body>
<div class="card">
<div class="icon">⚠</div>
<h1>{title}</h1>
<div class="msg">{message}</div>
</div>
</body>
</html>"#
    )
}

/// 健康检查响应
pub fn health_json() -> &'static str {
    r#"{"status":"ok"}"#
}

/// 分享元数据 JSON（供前端倒计时用）
pub fn share_meta_json(
    token: &str,
    expires_at: Option<&str>,
    max_downloads: Option<u64>,
    download_count: u64,
    hash: &str,
) -> String {
    let expires = match expires_at {
        Some(t) => format!("\"{t}\""),
        None => "null".to_string(),
    };
    let max_dl = match max_downloads {
        Some(n) => n.to_string(),
        None => "null".to_string(),
    };
    let hash_val = if hash.is_empty() {
        "null".to_string()
    } else {
        format!("\"{}\"", html_escape(hash))
    };
    format!(
        r#"{{"token":"{}","expiresAt":{},"maxDownloads":{},"downloadCount":{},"hash":{}}}"#,
        html_escape(token),
        expires,
        max_dl,
        download_count,
        hash_val,
    )
}

/// 密码输入页面（设置了密码的分享访问时显示）
/// `kind` = "download" 或 "upload"，决定提交后跳转的路径前缀
pub fn password_input_page(token: &str, kind: &str) -> String {
    let token = html_escape(token);
    let kind = html_escape(kind);
    let action = match kind.as_str() {
        "upload" => format!("/u/{}", token),
        _ => format!("/d/{}", token),
    };
    format!(
        r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>需要密码</title>
<style>
* {{ box-sizing: border-box; margin: 0; padding: 0; }}
body {{ font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif; background: #0f1117; color: #e4e6eb; min-height: 100vh; display: flex; align-items: center; justify-content: center; padding: 20px; }}
.card {{ background: #1a1d27; border: 1px solid #2a2f3d; border-radius: 12px; padding: 40px; max-width: 400px; width: 100%; text-align: center; box-shadow: 0 8px 32px rgba(0,0,0,0.4); }}
.icon {{ font-size: 40px; margin-bottom: 16px; }}
h1 {{ font-size: 18px; margin-bottom: 8px; color: #fff; }}
.subtitle {{ color: #8b92a5; font-size: 13px; margin-bottom: 24px; }}
.input {{ width: 100%; padding: 12px; background: #0f1117; border: 1px solid #3a4055; border-radius: 8px; color: #e4e6eb; font-size: 14px; margin-bottom: 16px; }}
.input:focus {{ outline: none; border-color: #4a9eff; }}
.btn {{ width: 100%; padding: 12px; background: #4a9eff; color: #fff; border: none; border-radius: 8px; font-size: 14px; font-weight: 600; cursor: pointer; }}
.btn:hover {{ background: #3a8eef; }}
.error {{ color: #ef4444; font-size: 12px; margin-bottom: 12px; display: none; }}
</style>
</head>
<body>
<div class="card">
<div class="icon">🔒</div>
<h1>需要访问密码</h1>
<div class="subtitle">此链接受密码保护，请输入密码继续</div>
<form method="GET" action="{action}" id="pwd-form">
<input type="password" class="input" name="pwd" placeholder="输入密码" autofocus id="pwd-input">
<div class="error" id="err"></div>
<button type="submit" class="btn">确认</button>
</form>
</div>
<script>
// 检查 URL 中是否有错误标记（401 状态码表示密码错误）
if (window.location.search.includes('pwd=')) {{
  document.getElementById('err').textContent = '密码错误，请重试';
  document.getElementById('err').style.display = 'block';
  document.getElementById('pwd-input').value = new URLSearchParams(window.location.search).get('pwd') || '';
}}
</script>
</body>
</html>"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_form_page_contains_selection_summary_and_actions() {
        let html = upload_form_page("token123", "测试收件箱", 32 * 1024 * 1024);

        assert!(html.contains("id=\"selection-summary\""));
        assert!(html.contains("id=\"clear-btn\""));
        assert!(html.contains("本次上传"));
        assert!(html.contains("支持拖拽文件"));
    }
}
