#!/usr/bin/env bash
# AutoSync 三平台一键打包脚本（macOS 本机交叉编译方案）
#
# 前提条件（在 macOS 上运行）：
#   1. Xcode Command Line Tools（macOS 原生构建）
#   2. cargo-bundle: cargo install cargo-bundle
#   3. mingw-w64: brew install mingw-w64
#   4. zig + cargo-zigbuild: pip install ziglang, cargo install cargo-zigbuild
#   5. target/x86_64-unknown-linux-gnu 已通过 rustup 安装
#   6. target/win-deps/  已预置交叉编译的 libvpx.a / libopus.a + 头文件
#   7. target/linux-deps/ 已预置 libvpx.a / libopus.a / libasound.so.2 + 头文件 + .pc
#
# 产物：
#   dist/AutoSync-<version>-macos.dmg            (macOS)
#   dist/AutoSync-<version>-windows-x86_64.zip   (Windows, mingw 交叉编译)
#   dist/AutoSync-<version>-linux-x86_64.tar.gz  (Linux, zig 交叉编译)
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

VERSION="$(grep -m1 '^version' Cargo.toml | sed -E 's/.*"([^"]+)".*/\1/')"
APP_NAME="AutoSync"
DIST_DIR="${ROOT_DIR}/dist"
WIN_DEPS="${ROOT_DIR}/target/win-deps"
LINUX_DEPS="${ROOT_DIR}/target/linux-deps"
mkdir -p "$DIST_DIR"

echo "================================================"
echo "  AutoSync v${VERSION} 三平台打包"
echo "  项目目录: ${ROOT_DIR}"
echo "================================================"
echo ""

# ===== 1. macOS（本机构建 + cargo-bundle + hdiutil）=====
echo "==> [1/3] macOS 打包"
bash scripts/build-macos.sh
echo ""

# ===== 2. Windows（mingw-w64 交叉编译）=====
echo "==> [2/3] Windows 打包 (mingw 交叉编译)"

if [ ! -d "$WIN_DEPS/lib" ]; then
    echo "    跳过：未找到 ${WIN_DEPS}/lib"
    echo "    请先预置 Windows 交叉编译的 libvpx.a / libopus.a"
else
    export VPX_LIB_DIR="${WIN_DEPS}/lib"
    export VPX_INCLUDE_DIR="${WIN_DEPS}/include"
    export VPX_VERSION="1.14.1"
    export VPX_STATIC=1
    # audiopus_sys 的 OPUS_LIB_DIR 会自动追加 /lib，设为父目录
    export OPUS_LIB_DIR="${WIN_DEPS}"
    export OPUS_NO_PKG=1
    export OPUS_STATIC=1
    export BINDGEN_EXTRA_CLANG_ARGS="--target=x86_64-pc-windows-gnu --sysroot=$(x86_64-w64-mingw32-gcc -print-sysroot) -I${WIN_DEPS}/include"

    cargo build --release --target x86_64-pc-windows-gnu

    WIN_ZIP="${APP_NAME}-${VERSION}-windows-x86_64.zip"
    (cd target/x86_64-pc-windows-gnu/release && \
        zip -r "${DIST_DIR}/${WIN_ZIP}" autosync.exe)
    echo "    Windows 产物：dist/${WIN_ZIP}"
fi
echo ""

# ===== 3. Linux（cargo-zigbuild 交叉编译）=====
echo "==> [3/3] Linux 打包 (cargo-zigbuild 交叉编译)"

if ! command -v cargo-zigbuild >/dev/null 2>&1; then
    echo "    跳过：未安装 cargo-zigbuild (pip install ziglang && cargo install cargo-zigbuild)"
elif [ ! -d "$LINUX_DEPS/lib" ]; then
    echo "    跳过：未找到 ${LINUX_DEPS}/lib"
    echo "    请先预置 Linux 交叉编译的 libvpx.a / libopus.a / libasound.so.2"
else
    export PKG_CONFIG_ALLOW_CROSS=1
    export PKG_CONFIG_PATH="${LINUX_DEPS}/lib/pkgconfig"
    export PKG_CONFIG_SYSROOT_DIR="${LINUX_DEPS}"
    export VPX_LIB_DIR="${LINUX_DEPS}/lib"
    export VPX_INCLUDE_DIR="${LINUX_DEPS}/include"
    export VPX_VERSION="1.14.1"
    export VPX_STATIC=1
    export OPUS_LIB_DIR="${LINUX_DEPS}"
    export OPUS_NO_PKG=1
    export OPUS_STATIC=1
    export BINDGEN_EXTRA_CLANG_ARGS="--target=x86_64-linux-gnu --sysroot=${LINUX_DEPS} -I${LINUX_DEPS}/include"

    # 使用 glibc 2.34 以匹配 Debian Bookworm 的 libasound.so 符号版本
    cargo zigbuild --release --target x86_64-unknown-linux-gnu.2.34

    LINUX_TAR="${APP_NAME}-${VERSION}-linux-x86_64.tar.gz"
    tar -czf "${DIST_DIR}/${LINUX_TAR}" \
        -C target/x86_64-unknown-linux-gnu/release autosync
    echo "    Linux 产物：dist/${LINUX_TAR}"
fi
echo ""

echo "================================================"
echo "  打包完成！产物列表："
echo "================================================"
ls -lh "${DIST_DIR}/"*.dmg "${DIST_DIR}/"*.zip "${DIST_DIR}/"*.tar.gz 2>/dev/null || true
