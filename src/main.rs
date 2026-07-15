// AutoSync 主入口：默认启动 GUI，加 --cli 标志或子命令进入纯 CLI 模式

use clap::{Parser, Subcommand};

mod app;
mod cli;
mod config;
mod logger;
mod screen_share;
mod share;
mod space_scanner;
mod sync_db;
mod sync_engine;
mod transfer;
mod updater;
mod volume_monitor;

/// 命令行顶层参数
#[derive(Parser, Debug)]
#[command(name = "autosync", version, about = "差异化文件备份同步工具")]
pub struct Cli {
    /// 启用纯 CLI 模式（不启动 GUI）
    #[arg(long)]
    pub cli: bool,

    /// 可选子命令
    #[command(subcommand)]
    pub command: Option<CliCommand>,
}

/// CLI 子命令枚举
#[derive(Subcommand, Debug)]
pub enum CliCommand {
    /// 初始化默认配置文件
    Init,
    /// 执行一次同步
    Sync(SyncArgs),
    /// 监听卷挂载并自动同步
    Watch,
    /// 列出当前可用卷
    List,
    /// 查看当前配置
    Config,
}

/// sync 子命令参数
#[derive(clap::Args, Debug)]
pub struct SyncArgs {
    /// 覆盖配置中的 source 源目录
    #[arg(long)]
    pub source: Option<String>,

    /// 覆盖配置中的同步目标（可多次指定以同步到多个目标）
    #[arg(long = "target", value_name = "TARGET")]
    pub targets: Vec<String>,

    /// 移动模式：复制成功后删除源文件，释放电脑存储空间。
    /// ⚠️ 源文件将被删除，请确保外接磁盘已就绪且数据安全
    #[arg(long)]
    pub move_mode: bool,

    /// 同步变体：update（默认，仅复制）/ mirror（镜像，删除目标孤立文件）/ twoway（双向，占位）
    #[arg(long)]
    pub variant: Option<String>,

    /// 预览模式：仅列出将执行的操作，不实际复制/删除任何文件
    #[arg(long)]
    pub dry_run: bool,

    /// 并行复制线程数（0/1=串行，>1=并行，覆盖配置）
    #[arg(long)]
    pub workers: Option<u32>,

    /// 启用复制后哈希校验（覆盖配置）
    #[arg(long)]
    pub verify_hash: bool,

    /// 启用重命名检测（覆盖配置）
    #[arg(long)]
    pub detect_renames: bool,

    /// 跳过交互式确认（包括磁盘空间不足等警告）
    #[arg(long, short = 'y')]
    pub yes: bool,
}

fn main() {
    // 初始化日志系统，WorkerGuard 需在 main 中持有以保证日志刷新
    let _guard = logger::init().expect("日志初始化失败");

    let args = Cli::parse();

    // 有 --cli 标志或子命令时走 CLI 分发，否则启动 GUI
    let result = if args.cli || args.command.is_some() {
        match args.command {
            Some(cmd) => cli::run(cmd),
            None => {
                println!("请指定子命令，使用 --help 查看可用命令");
                Ok(())
            }
        }
    } else {
        app::run_gui()
    };

    if let Err(e) = result {
        eprintln!("错误: {e:#}");
        std::process::exit(1);
    }
}
