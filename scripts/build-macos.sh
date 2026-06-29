#!/usr/bin/env bash
# AutoSync macOS 一键打包脚本
# 产物：dist/AutoSync-<version>-macos.dmg
# 依赖：cargo-bundle (cargo install cargo-bundle)、macOS 系统工具 (hdiutil/iconutil)
set -euo pipefail

# 项目根目录（脚本位于 scripts/ 下，向上取一层）
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# 从 Cargo.toml 读取版本号，便于动态命名产物
VERSION="$(grep -m1 '^version' Cargo.toml | sed -E 's/.*"([^"]+)".*/\1/')"
APP_NAME="AutoSync"
APP_BUNDLE="${APP_NAME}.app"
DMG_NAME="${APP_NAME}-${VERSION}-macos.dmg"
DMG_PATH="dist/${DMG_NAME}"

echo "==> 构建版本: ${VERSION}"
echo "==> 项目目录: ${ROOT_DIR}"

# 1. Release 编译
echo "==> [1/4] cargo build --release"
cargo build --release

# 2. 检查 cargo-bundle 是否安装
if ! command -v cargo-bundle >/dev/null 2>&1; then
    echo "错误：未找到 cargo-bundle，请先执行：cargo install cargo-bundle"
    exit 1
fi

# 3. 生成 .app bundle
echo "==> [2/4] cargo bundle --release"
cargo bundle --release

APP_PATH="target/release/bundle/osx/${APP_BUNDLE}"
if [ ! -d "$APP_PATH" ]; then
    echo "错误：未找到生成的 .app：${APP_PATH}"
    exit 1
fi

# 4. 打包为 DMG
echo "==> [3/4] 创建 DMG：${DMG_PATH}"
mkdir -p dist
# 若已存在旧 DMG 则删除，-ov 会覆盖；这里显式删除避免交互
rm -f "$DMG_PATH"
hdiutil create -volname "$APP_NAME" -srcfolder "$APP_PATH" -ov -format UDZO "$DMG_PATH"

echo "==> [4/4] 完成"
echo "产物：$(cd dist && pwd)/${DMG_NAME}"
ls -lh "$DMG_PATH"
