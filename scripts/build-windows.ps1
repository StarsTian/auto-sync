# AutoSync Windows 一键打包脚本
# 产物：dist\AutoSync-<version>-windows.msi
#
# 依赖说明（运行前需在本机准备）：
#   1. MSVC 工具链（rustup default stable-x86_64-pc-windows-msvc）
#   2. WiX Toolset v3（https://wixtoolset.org/releases/，需将 bin 加入 PATH）
#   3. cargo-wix：cargo install cargo-wix
#
# 使用：在 PowerShell 中执行  .\scripts\build-windows.ps1
$ErrorActionPreference = "Stop"

# 切换到项目根目录（脚本位于 scripts\ 下）
$RootDir = Split-Path -Parent $PSScriptRoot
Set-Location $RootDir

# 从 Cargo.toml 读取版本号
$cargoContent = Get-Content "Cargo.toml" -Raw
$versionMatch = [regex]::Match($cargoContent, '(?m)^version\s*=\s*"([^"]+)"')
if (-not $versionMatch.Success) {
    Write-Error "无法从 Cargo.toml 读取 version"
    exit 1
}
$Version = $versionMatch.Groups[1].Value
$AppName = "AutoSync"
$MsiName = "$AppName-$Version-windows.msi"
$MsiPath = "dist\$MsiName"

Write-Host "==> 构建版本: $Version"
Write-Host "==> 项目目录: $RootDir"

# 1. Release 编译
Write-Host "==> [1/4] cargo build --release"
cargo build --release
if ($LASTEXITCODE -ne 0) { Write-Error "cargo build 失败"; exit 1 }

# 2. 检查 cargo-wix 是否可用
if (-not (Get-Command cargo-wix -ErrorAction SilentlyContinue)) {
    Write-Error "未找到 cargo-wix，请先执行：cargo install cargo-wix"
    exit 1
}

# 3. 准备 staging 目录，拷贝 exe 与图标
Write-Host "==> [2/4] 准备 staging 目录"
$Staging = "target\wix"
New-Item -ItemType Directory -Force -Path $Staging | Out-Null
Copy-Item -Path "target\release\autosync.exe" -Destination "$Staging\autosync.exe" -Force
Copy-Item -Path "assets\icon.ico" -Destination "$Staging\icon.ico" -Force

# 4. 确保 dist 存在并生成 MSI
Write-Host "==> [3/4] cargo wix 生成 MSI：$MsiPath"
New-Item -ItemType Directory -Force -Path "dist" | Out-Null
# -i 指定图标；--no-build 复用已编译产物；--output 指定输出
cargo wix --no-build -i assets\icon.ico --output "$MsiPath"
if ($LASTEXITCODE -ne 0) { Write-Error "cargo wix 失败"; exit 1 }

Write-Host "==> [4/4] 完成"
$FullMsi = (Resolve-Path $MsiPath).Path
Write-Host "产物：$FullMsi"
Get-Item $MsiPath | Format-List Name, Length, FullName
