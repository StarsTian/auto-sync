# AutoSync Windows 交叉编译 Dockerfile
# 基于 ubuntu:22.04，使用 mingw-w64 交叉编译 Windows 版本
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# 安装系统依赖：mingw-w64 + Rust + 构建工具
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates build-essential pkg-config \
    mingw-w64 nasm yasm git \
    && rm -rf /var/lib/apt/lists/*

# 安装 Rust
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable
ENV PATH="/root/.cargo/bin:${PATH}"

# 添加 Windows GNU target
RUN rustup target add x86_64-pc-windows-gnu

# 交叉编译 libvpx for Windows（静态库）
RUN git clone --depth 1 --branch v1.14.1 https://chromium.googlesource.com/webm/libvpx.git /tmp/libvpx && \
    cd /tmp/libvpx && \
    LDFLAGS="-L/usr/x86_64-w64-mingw32/lib" \
    ./configure \
        --target=x86_64-win64-gcc \
        --enable-static \
        --disable-shared \
        --disable-unit-tests \
        --disable-examples \
        --prefix=/usr/x86_64-w64-mingw32 && \
    make -j$(nproc) && \
    make install && \
    rm -rf /tmp/libvpx

# 交叉编译 opus for Windows（静态库）
RUN curl -sL https://archive.mozilla.org/pub/opus/opus-1.5.2.tar.gz | tar xz -C /tmp && \
    cd /tmp/opus-1.5.2 && \
    ./configure \
        --host=x86_64-w64-mingw32 \
        --enable-static \
        --disable-shared \
        --prefix=/usr/x86_64-w64-mingw32 && \
    make -j$(nproc) && \
    make install && \
    rm -rf /tmp/opus-1.5.2

WORKDIR /build

# 配置 mingw 为 cargo 的链接器
ENV CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc
ENV CC_x86_64_pc_windows_gnu=x86_64-w64-mingw32-gcc
ENV CXX_x86_64_pc_windows_gnu=x86_64-w64-mingw32-g++
ENV AR_x86_64_pc_windows_gnu=x86_64-w64-mingw32-ar
