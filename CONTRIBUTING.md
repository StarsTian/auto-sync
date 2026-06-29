# 贡献指南 / Contributing

感谢你对 AutoSync 的兴趣！本文档说明如何参与开发。
Thanks for your interest in AutoSync! This guide explains how to contribute.

---

## 环境准备 / Prerequisites

- Rust 工具链：stable，edition 2021（`rustup default stable`）
- Git
- macOS / Windows / Linux 任一平台均可开发
- （可选）`cargo install cargo-bundle`（macOS 打包）、`cargo install cargo-wix`（Windows 打包）

```bash
git clone https://github.com/<your-github-username>/auto-sync.git
cd auto-sync
cargo build
cargo test
```

---

## 开发流程 / Workflow

1. **找议题**：在 Issues 中挑选未认领的 issue，或新建 issue 描述你想做的改动
2. **开分支**：从 `main` 拉取特性分支
   ```bash
   git checkout -b feat/your-feature
   ```
3. **开发**：遵循下方「代码规范」，保持最小改动
4. **自测**：提交前必须通过全部检查（见下方「提交前检查」）
5. **提交 PR**：描述清楚改动目的与影响范围，关联对应 issue

---

## 提交前检查 / Pre-commit Checks

提交前请确保以下三项全部通过（CI 会校验）：

```bash
# 1. 编译零错误
cargo build

# 2. 全部测试通过
cargo test

# 3. Clippy 零错误
cargo clippy -- -D warnings
```

> 当前基线：33 个单元测试全通过。

---

## 代码规范 / Code Conventions

AutoSync 是一个对内存安全与性能有硬约束的项目，请严格遵守以下约定：

### OOM 防御硬约束（不可违反）

- **所有失败集合必须有界**：上限 1000 条 + `truncated_failures` 计数器，使用 `push_failure_bounded` helper
- **所有 channel 必须有界**：进度 channel=64、日志 channel=256、挂载事件=64、并行任务=256、结果=64，并用 `try_send`（结果 channel 容量 >> worker 数时可用阻塞 `send`）
- **同步数据库有界**：加载上限 100MB / 50 万条记录，使用 `db.insert_record()` 而非直接 `db.records.insert()`
- **数据库写入必须原子**：写 `.db.tmp` + `fsync` + `rename`
- **版本扫描上限 10000**，避免内存堆积

### 同步引擎约定

- **流式遍历优先**：使用 `walkdir` 流式处理，O(1) 内存，**不要**预收集全部文件路径到 `Vec`
- **增量更新同步数据库**：复用 `size + mtime` 匹配的记录，仅对新/变更文件计算哈希，**避免全表重建**
- **避免重复哈希**：`rename_detection_pass` 计算的哈希必须缓存进 db 记录，`update_sync_db` 复用
- **重命名检测**：用 `HashMap<(hash,size), Vec<String>>` 反向索引 O(1) 查找，跳过 0 字节文件，rename 后必须校验哈希一致再提交
- **缓存感知 I/O**：源文件用 `F_RDAHEAD` 预读；`F_NOCACHE` **仅**用于写入外接磁盘的目标文件，**不要**用于源文件
- **Watch 模式固定 Copy**：自动触发禁止 Move 模式（误删源文件风险高）
- **保护目录**：`version_root` + `meta_dir` 必须从 `delete_orphans` 排除

### 传输模块约定

- 信令用长度前缀 JSON（4 字节大端 + JSON body）
- 文件完整性用 xxh3 校验
- 文件名仅 basename（防路径穿越攻击）
- mDNS 服务类型固定 `_autosync._tcp.local.`
- 接收服务用 oneshot stop signal 实现优雅关闭

### 通用风格

- **最小改动优先**：不做超出请求范围的"顺手改进"
- **注释语言**：跟随现有代码使用中文注释
- **错误处理**：使用 `anyhow` + `thiserror`，边界处（用户输入、外部 API）才校验
- **不引入不必要依赖**：新增依赖需在 PR 中说明理由
- **不创建多余文件**：优先编辑现有文件

---

## 提交信息规范 / Commit Messages

建议使用 [Conventional Commits](https://www.conventionalcommits.org/)：

```
<type>: <简短描述>

<可选正文，说明 why>
```

常用 type：

| type | 用途 |
|------|------|
| `feat` | 新功能 |
| `fix` | Bug 修复 |
| `perf` | 性能优化 |
| `refactor` | 重构（不改变行为） |
| `docs` | 文档 |
| `test` | 测试 |
| `chore` | 构建/工具/依赖 |

示例：
```
feat: 支持文件夹递归传输
fix: 0 字节文件误触发重命名检测
perf: 用反向索引加速重命名查找至 O(1)
```

---

## PR 检查清单 / PR Checklist

提交 PR 前请自检：

- [ ] `cargo build` 零错误
- [ ] `cargo test` 全通过
- [ ] `cargo clippy -- -D warnings` 零错误
- [ ] 新增功能有对应测试
- [ ] 新增集合/channel 遵守 OOM 有界约束
- [ ] 遍历为流式，不预收集大 Vec
- [ ] 注释使用中文，风格与周边代码一致
- [ ] 提交信息符合 Conventional Commits
- [ ] PR 描述说明改动目的与影响

---

## 报告 Bug / Reporting Bugs

提 Issue 时请包含：

1. **平台与版本**：操作系统、AutoSync 版本（或 commit hash）
2. **复现步骤**：尽可能最小化
3. **预期 vs 实际行为**
4. **日志**：如有，附上相关日志输出
5. **配置**：脱敏后的 `config.toml`（如相关）

---

## 行为准则 / Code of Conduct

请保持友善与尊重。对技术问题就事论事，不针对个人。
攻击性、歧视性或骚扰性言行不会被容忍。

Please be friendly and respectful. Disagreements are fine; personal attacks are not.

---

感谢你的贡献！/ Thanks for contributing!
