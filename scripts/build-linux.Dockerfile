# AutoSync Linux 构建 Dockerfile
# 基于 ubuntu:22.04，安装 Rust + C 依赖后编译
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive
ENV PKG_CONFIG_PATH=/usr/lib/x86_64-linux-gnu/pkgconfig:/usr/share/pkgconfig

# 安装系统依赖
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates build-essential pkg-config \
    libvpx-dev libopus-dev libasound2-dev \
    libgtk-3-dev libxcb-shape0-dev libxcb-xfixes0-dev \
    libxkbcommon-dev libxcb-cursor-dev \
    && rm -rf /var/lib/apt/lists/*

# 安装 Rust
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable
ENV PATH="/root/.cargo/bin:${PATH}"

# 工作目录
WORKDIR /build
