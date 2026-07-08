// 链接分享模块
//
// 将本机作为服务端存储空间，通过短链接 URL 让其他用户（浏览器即可）下载文件或上传文件。
//
// 模块组织：
// - store: 分享元数据存储（token ↔ 文件/目录映射），线程安全 + JSON 持久化
// - server: axum HTTP 服务器启动/停止
// - handlers: HTTP 路由处理函数（下载/上传/管理 API）
// - templates: 上传页面 HTML 模板
// - error: 错误类型
//
// 后台任务模式与项目其他模块一致：
//   std::thread + 独立 tokio runtime + crossbeam channel

pub mod error;
pub mod handlers;
pub mod server;
pub mod store;
pub mod templates;

pub use error::ShareError;
pub use server::{start_share_server, ShareStopTx};
pub use store::{ShareExpirePreset, ShareKind, ShareManager, ShareRecord, MAX_SHARES};
