#!/usr/bin/env bash
# AutoSync 版本号同步脚本
# 用法: ./scripts/bump-version.sh <version>
# 示例: ./scripts/bump-version.sh 0.2.0
# 示例: ./scripts/bump-version.sh 0.2.0-beta.1
#
# 自动同步 Cargo.toml 中 package.version 和 [package.metadata.bundle].version
set -euo pipefail

if [ $# -lt 1 ]; then
    echo "用法: $0 <version>"
    echo "示例: $0 0.2.0"
    echo "      $0 0.2.0-beta.1"
    exit 1
fi

VERSION="$1"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CARGO_TOML="${ROOT_DIR}/Cargo.toml"

if [ ! -f "$CARGO_TOML" ]; then
    echo "错误：未找到 ${CARGO_TOML}"
    exit 1
fi

# 验证版本号格式
if ! echo "$VERSION" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9.]+)?$'; then
    echo "错误：版本号格式无效，应为 semver 格式如 0.2.0 或 0.2.0-beta.1"
    exit 1
fi

echo "==> 同步版本号到: ${VERSION}"

# 使用 sed 替换 [package] 下的 version（第一处匹配）
sed -i.bak -E 's/^(version)[[:space:]]*=[[:space:]]*"[^"]*"/\1 = "'"${VERSION}"'"/' "$CARGO_TOML"

# 替换 [package.metadata.bundle] 下的 version（第二处匹配）
# 使用 awk 精确替换 bundle 段中的 version
awk -v v="$VERSION" '
/^\\[package\\.metadata\\.bundle\\]/ { in_bundle=1 }
/^\\[/ && !/^\\[package\\.metadata\\.bundle\\]/ { in_bundle=0 }
in_bundle && /^[[:space:]]*version[[:space:]]*=/ {
    sub(/version[[:space:]]*=[[:space:]]*"[^"]*"/, "version = \"" v "\"")
}
{ print }
' "$CARGO_TOML" > "${CARGO_TOML}.tmp" && mv "${CARGO_TOML}.tmp" "$CARGO_TOML"

rm -f "${CARGO_TOML}.bak"

# 验证替换结果
PKG_VERSION=$(grep -m1 '^version' "$CARGO_TOML" | sed -E 's/.*"([^"]+)".*/\1/')
echo "==> package.version = ${PKG_VERSION}"
echo "==> 版本号同步完成"
