<div align="center">

# AutoSync

**差异化文件备份同步工具 / Differential File Backup & Sync Tool**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-2021-orange.svg)](https://www.rust-lang.org/)
[![Platform](https://img.shields.io/badge/Platform-macOS%20%7C%20Windows%20%7C%20Linux-lightgrey.svg)](#平台支持)
[![Tests](https://img.shields.io/badge/Tests-33%20passed-brightgreen.svg)](#开发与测试)

跨平台、轻量、内存安全的本地文件同步工具，专为「电脑 → 外接磁盘」备份场景设计。
支持 GUI 与 CLI 双模式、版本化、重命名检测、LAN 设备间传输。

A cross-platform, lightweight, memory-safe local file sync tool designed for
"computer → external disk" backup scenarios. Ships with both GUI and CLI,
versioning, rename detection, and LAN device-to-device transfer.

</div>

---

> **EN** · AutoSync is a Rust-based differential backup/sync tool. It detects
> changes by `size + mtime`, copies only what changed, and protects your
> machine from OOM via streaming traversal and bounded collections. Watch mode
> auto-syncs when an external disk is mounted. A built-in LAN transfer module
> (mDNS + TCP + xxh3 verification) lets you send files between devices on the
> same network. See [Features](#features--特性) and [Quick Start](#quick-start--快速开始).
> The rest of this README is in Chinese.

---

## 目录 / Table of Contents

- [特性](#特性--features)
- [平台支持](#平台支持)
- [安装](#安装)
- [Quick Start](#quick-start--快速开始)
- [配置说明](#配置说明)
- [从源码构建](#从源码构建)
- [项目架构](#项目架构)
- [开发与测试](#开发与测试)
- [路线图](#路线图)
- [贡献](#贡献)
- [协议](#协议)

---

## 特性 / Features

### 核心同步
- **差异化复制**：基于 `size + mtime` 判断，仅复制发生变化的文件，避免无谓重传
- **Copy / Move 双模式**：Copy 保留源文件；Move 在复制并校验成功后删除源文件，释放电脑存储
- **同步变体**：`update`（仅复制）/ `mirror`（镜像，删除目标孤立文件）/ `twoway`（双向，占位）
- **Dry-run 预览**：仅列出将执行的操作（新建/更新/删除），不实际写入任何文件
- **磁盘空间预检**：同步前估算所需字节数，空间不足时警告并交互确认

### 可靠性
- **文件版本化**：覆盖前将旧版本移入 `.autosync-versions` 保留，可配置保留版本数
- **xxh3 哈希校验**：复制后可选校验源/目标哈希一致性，不匹配自动删除损坏副本
- **重命名检测**：基于同步数据库（`sync.db`）+ 反向索引 O(1) 查找，重命名走 `rename` 而非重传
- **原子写入**：同步数据库通过 `.tmp` + `fsync` + `rename` 原子落盘，防止崩溃损坏
- **取消机制**：`SyncCancel` 原子标志，逐文件检查，Ctrl-C 优雅退出

### 性能
- **并行复制**：可配置 worker 数（默认串行，>1 启用多线程），有界 channel 提供背压
- **流式遍历**：O(1) 内存，不预收集全部文件路径
- **缓存感知 I/O**：源文件用 `F_RDAHEAD` 预读，目标文件在外接磁盘时用 `F_NOCACHE` 避免污染系统缓存
- **线程局部缓冲复用**：1MB buffer 复用，避免反复分配

### OOM 防御（硬约束）
- 所有失败集合（`SyncStats` / `MoveStats` / `DeleteStats`）上限 1000 条 + 截断计数器
- 进度 / 日志 / 挂载事件通道均为有界 channel + `try_send`
- 同步数据库加载上限 100MB / 50 万条记录
- 版本扫描上限 10000，避免内存堆积

### 自动化
- **Watch 模式**：监听外接磁盘挂载事件，自动触发同步（固定 Copy 模式，避免误删源文件）
- **多目标同步**：一次同步到多个磁盘
- **排除规则**：名称段精确匹配（`exclude_names`）+ glob 模式（`exclude`），预编译复用
- **常用排除预设**：内置 `node_modules` / `.git` / `target` / `__pycache__` 等一键添加

### 空间清理
- 扫描占用最大的 Top-N 文件夹 / 文件
- 支持移动到外接磁盘或直接删除

### LAN 文件传输
- 基于 **mDNS**（`_autosync._tcp.local.`）自动发现同网段设备
- **TCP + 长度前缀 JSON 信令 + xxh3 校验**，传输完整后校验哈希
- 双向收发：常驻接收服务 + 按需发送
- 安全：仅 basename 文件名（防路径穿越）、协议版本握手、有界 channel、支持取消

### 界面
- **GUI**（egui）：Refined Industrial Dashboard 设计，左侧导航 + 6 个页面
  - 概览 / 配置 / 同步 / 日志 / 空间清理 / 局域网传输
- **CLI**（clap）：完整子命令 + indicatif 进度条，适合脚本化与无头环境

---

## 平台支持

| 平台 | 同步 | Watch 挂载监听 | GUI | 打包 |
|------|:----:|:--------------:|:---:|:----:|
| macOS | ✅ | ✅（FSEvents） | ✅ | DMG |
| Windows | ✅ | ✅（轮询） | ✅ | MSI |
| Linux | ✅ | ✅（轮询） | ✅ | 源码编译 |

> Bluetooth 传输在 v1 未实现，UI 不暴露入口以避免用户困惑；远期版本考虑加入。

---

## 安装

### 方式一：下载预编译包

前往 [Releases 页面](../../releases) 下载对应平台的安装包：

- **macOS**：`AutoSync-<version>-macos.dmg`
- **Windows**：`AutoSync-<version>-windows.exe` / `.msi`

> macOS 首次打开如提示"无法验证开发者"，请在「系统设置 → 隐私与安全性」中点击「仍要打开」。

### 方式二：从源码编译

需要 Rust 工具链（stable，edition 2021）：

```bash
git clone https://github.com/<your-github-username>/auto-sync.git
cd auto-sync
cargo build --release
# 可执行文件位于 target/release/autosync
```

打包为平台安装包见 [从源码构建](#从源码构建)。

---

## Quick Start / 快速开始

### GUI 模式（默认）

直接运行二进制即可打开图形界面：

```bash
autosync
```

在「配置」页面设置源目录与同步目标，回到「同步」页面点击开始。

### CLI 模式

```bash
# 1. 初始化默认配置（生成 ~/.config/autosync/config.toml）
autosync init

# 2. 查看当前配置
autosync config

# 3. 列出可用卷（外接磁盘会被标注 [匹配配置]）
autosync list

# 4. 预览将执行的操作（不写入任何文件）
autosync sync --dry-run

# 5. 执行同步（复制模式）
autosync sync

# 6. 移动模式（复制成功后删除源文件，释放电脑空间）
autosync sync --move

# 7. 监听外接磁盘挂载，自动同步
autosync watch
```

#### 常用 CLI 参数

| 参数 | 说明 |
|------|------|
| `--source <PATH>` | 覆盖配置中的源目录 |
| `--target <NAME>` | 覆盖同步目标（可多次指定） |
| `--move` | 移动模式（复制后删源） |
| `--variant update\|mirror` | 同步变体 |
| `--dry-run` | 预览模式 |
| `--workers <N>` | 并行线程数（0/1=串行） |
| `--verify-hash` | 启用 xxh3 哈希校验 |
| `--detect-renames` | 启用重命名检测 |
| `-y, --yes` | 跳过交互确认 |

完整参数：`autosync --help` / `autosync sync --help`

---

## 配置说明

配置文件路径：`~/.config/autosync/config.toml`（macOS/Linux）或
`%APPDATA%\autosync\config.toml`（Windows）。

```toml
source = "/Users/you/Documents"
targets = ["MyBackupDisk", "/absolute/path/also/works"]
mode = "manual"
delete_orphans = false
sync_variant = "update"      # update | mirror | twoway
parallel_workers = 1         # 0/1=串行, >1=并行
verify_hash = false
detect_renames = false

# 版本化：覆盖前保留旧版本
versioning = false
versioning_keep = 5

# 按名称排除（精确匹配路径任一段）
exclude_names = ["node_modules", ".git", "target", "__pycache__", ".DS_Store"]

# glob 排除模式（高级用法）
exclude = ["**/.DS_Store", "**/.Trash/**"]
```

- **`targets`**：卷名（macOS 拼接 `/Volumes/<name>`，Linux 拼接 `/media/<name>`，
  Windows 拼接 `<name>:\`）或绝对路径
- 所有新字段使用 `#[serde(default)]`，旧配置无需迁移即可升级

---

## 从源码构建

### 依赖

- Rust stable（edition 2021）
- macOS 打包额外需要：`cargo install cargo-bundle`
- Windows 打包额外需要：MSVC 工具链 + [WiX Toolset v3](https://wixtoolset.org/releases/) + `cargo install cargo-wix`

### macOS 打包为 DMG

```bash
bash scripts/build-macos.sh
# 产物：dist/AutoSync-<version>-macos.dmg
```

### Windows 打包为 MSI

```powershell
.\scripts\build-windows.ps1
# 产物：dist\AutoSync-<version>-windows.msi
```

---

## 项目架构

```
src/
├── main.rs              # 入口：默认 GUI，--cli 或子命令进入 CLI
├── cli.rs               # CLI 子命令分发：init / sync / watch / list / config
├── config.rs            # 配置加载/保存/目标解析/排除规则
├── sync_engine.rs       # 同步引擎核心：差异化复制/Move/版本化/重命名检测/并行
├── sync_db.rs           # 同步数据库（增量更新、原子写入、有界记录）
├── space_scanner.rs     # 空间清理扫描
├── volume_monitor.rs    # 外接磁盘挂载监听
├── logger.rs            # 日志系统
├── app/                 # GUI（egui）
│   ├── mod.rs           # 应用状态机 + 后台任务轮询
│   ├── theme.rs         # 设计令牌（颜色/字体/间距/阴影）
│   ├── ui_helpers.rs    # 可复用 UI 组件
│   ├── overview_page.rs # 概览页
│   ├── config_page.rs   # 配置页
│   ├── sync_page.rs     # 同步页
│   ├── logs_page.rs     # 日志页
│   ├── space_cleaner_page.rs
│   └── transfer_page.rs # LAN 传输页
└── transfer/            # LAN 文件传输
    ├── discovery.rs     # mDNS 服务注册/浏览
    ├── protocol.rs      # 长度前缀 JSON 信令 + xxh3 校验
    ├── sender.rs        # 发送方逻辑
    ├── server.rs        # 接收方常驻 TCP 服务
    └── error.rs         # 错误类型
```

### 设计原则

- **流式优先**：所有遍历使用 `walkdir` 流式处理，O(1) 内存
- **有界一切**：channel、失败集合、数据库记录均有界 + 截断计数
- **状态机 + 后台线程**：GUI 主线程每帧 `try_recv` 非阻塞拉取进度，重活儿在后台线程
- **SyncMode 与 SyncVariant 正交**：`Copy/Move` 管删源，`Update/Mirror/TwoWay` 管同步方向

---

## 开发与测试

```bash
# 编译
cargo build

# 运行全部测试
cargo test

# Clippy 检查（项目要求 0 错误）
cargo clippy -- -D warnings

# Release 构建
cargo build --release
```

> 当前测试覆盖：33 个单元测试全通过（含 transfer::protocol 帧编解码与哈希测试）。

---

## 路线图

- [x] 阶段 1：核心同步完善（delete_orphans、同步变体、Dry-run、版本化）
- [x] 阶段 2：性能与可靠性（并行复制、xxh3 校验、重命名检测、同步数据库）
- [x] LAN 文件传输（mDNS + TCP + xxh3）
- [ ] 阶段 3：定时调度（cron）、同步前后钩子、多 Profile、系统通知
- [ ] 阶段 4：远程后端抽象（StorageBackend trait）、SFTP、增量传输（rsync 算法）

详见 [feature-enhancement-roadmap.md](.trae/documents/feature-enhancement-roadmap.md)。

---

## 贡献

欢迎提交 Issue 与 Pull Request！请先阅读 [CONTRIBUTING.md](CONTRIBUTING.md)。

- 提交前请确保 `cargo test` 与 `cargo clippy -- -D warnings` 均通过
- 遵循现有代码风格：最小改动优先、流式遍历、有界集合、OOM 防御硬约束
- 提交信息建议使用 Conventional Commits（如 `feat:`, `fix:`, `docs:`）

---

## 协议

[MIT License](LICENSE) · Copyright © 2026 AutoSync
# auto-sync
