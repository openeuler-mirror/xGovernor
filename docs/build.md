# 从源码构建

本文介绍如何自己构建 xg-go 和 xg-server 的安装包，以及 xiaoO 的 ACP 预览构建。使用发布方提供的安装包时不需要阅读本文。

## 准备

在目标系统和架构上原生构建。Linux 支持 x86_64 和 aarch64，macOS 支持 arm64 和 x86_64。需要：

- macOS 使用 Xcode Command Line Tools（含 Clang 和系统 SDK）。Linux 使用 C 工具链（`cc`、`as`、`ld`、`ar`、glibc 开发头文件）、Git、curl、GNU tar、`xz`。
- Rust 1.90 或更高、Node.js 22.19 或更高（含 npm）、Python 3.11–3.14（含 pip 和 venv）。
- 能访问 Rust、Node.js、npm、Cargo 和 Python 的下载源，以及至少 15 GiB 磁盘空间。

安装主机须与构建主机操作系统、架构和 Python 主次版本一致。Linux 主机还需 glibc 兼容。macOS 请先确认 `python3 --version` 为所需版本，且已安装 Rust、Node.js 和 npm，然后直接跳到[构建安装包](#构建安装包)。以下工具下载命令适用于 Linux。

已有的工具可用 `rustc --version`、`node --version`、`python3 -m venv --help` 检查。缺少时，可用下面的命令安装到用户目录。这些命令会按固定的 SHA-256 校验下载的文件。

**Rust 1.90.0**（装在 `~/.cargo` 和 `~/.rustup`）：

```sh
(
    set -eu
    case "$(uname -m)" in
        x86_64)
            target=x86_64-unknown-linux-gnu
            sha256=20a06e644b0d9bd2fbdbfd52d42540bdde820ea7df86e92e533c073da0cdd43c
            ;;
        aarch64)
            target=aarch64-unknown-linux-gnu
            sha256=e3853c5a252fca15252d07cb23a1bdd9377a8c6f3efa01531109281ae47f841c
            ;;
        *) printf '%s\n' '仅支持 Linux x86_64 和 aarch64。' >&2; exit 1 ;;
    esac
    mkdir -p "$HOME/.local"
    scratch="$(mktemp -d "$HOME/.local/.rustup-install.XXXXXXXX")"
    trap 'rm -rf -- "$scratch"' EXIT
    cd "$scratch"
    url="https://static.rust-lang.org/rustup/archive/1.28.2/$target/rustup-init"
    curl --fail --silent --show-error --location "$url" --output rustup-init
    printf '%s  %s\n' "$sha256" rustup-init > pinned.sha256
    if [ ! -s rustup-init ] || [ ! -s pinned.sha256 ] || ! sha256sum --check --strict pinned.sha256; then
        printf '%s\n' 'rustup-init 的 SHA-256 校验失败，已停止安装。' >&2
        exit 1
    fi
    chmod 700 rustup-init
    ./rustup-init -y --no-modify-path --profile minimal --default-toolchain 1.90.0
    cargo --version
)
```

**Node.js 22.23.3**（装在 `~/.local/node`）。如需 dsh 所需的 Node.js 24.22.3，先执行 `export XG_NODE_VERSION=24.22.3`，再运行同一段命令，将安装到 `~/.local/node24`：

```sh
(
    set -eu
    version="${XG_NODE_VERSION:-22.23.3}"
    case "$version:$(uname -m)" in
        22.23.3:x86_64)
            arch=x64
            sha256=df450af89261115ef9f9e3830c3eeb2cc9213b63c720b1af623cb5dcbe2e02de
            ;;
        22.23.3:aarch64)
            arch=arm64
            sha256=a44aeb94849a299b22df10b9e622ec2f605c2183501bc40590705131de7c740f
            ;;
        24.22.3:x86_64)
            arch=x64
            sha256=4f2b175a6d53a5c617a80dba2676238a0688cef28c6da4eba35c7d844e66fcfb
            ;;
        24.22.3:aarch64)
            arch=arm64
            sha256=6e51a2ada00f0011cc266f65d98922b403d7ad88f809ca2aa615a5fe1ce6e86c
            ;;
        *) printf '%s\n' '仅支持示例所列 Node.js 版本及 Linux x86_64、aarch64。' >&2; exit 1 ;;
    esac
    mkdir -p "$HOME/.local"
    dest="$HOME/.local/node"
    if [ "$version" = 24.22.3 ]; then
        dest="$HOME/.local/node24"
    fi
    if [ -e "$dest" ] || [ -L "$dest" ]; then
        printf '安装目标 %s 已存在，请先移走该路径。\n' "$dest" >&2
        exit 1
    fi
    scratch="$(mktemp -d "$HOME/.local/.node-install.XXXXXXXX")"
    trap 'rm -rf -- "$scratch"' EXIT
    cd "$scratch"
    base="https://nodejs.org/dist/v$version"
    archive="node-v$version-linux-$arch.tar.xz"
    curl --fail --silent --show-error --location "$base/$archive" --output "$archive"
    printf '%s  %s\n' "$sha256" "$archive" > pinned.sha256
    if [ ! -s "$archive" ] || [ ! -s pinned.sha256 ] || ! sha256sum --check --strict pinned.sha256; then
        printf '%s\n' 'Node.js 归档的 SHA-256 校验失败，已停止解包。' >&2
        exit 1
    fi
    tar -xJf "$archive"
    extracted="${archive%.tar.xz}"
    if ! mv -T --no-clobber "$extracted" "$dest" || [ -e "$extracted" ]; then
        printf '无法安装到 %s，请检查目标是否已存在或是否可写。\n' "$dest" >&2
        exit 1
    fi
    export PATH="$dest/bin:$PATH"
    node --version
    npm --version
)
```

**Python**：检查 pip 和 venv 是否可用，失败时安装系统软件包（如 Debian 的 `python3-pip`、`python3-venv`）：

```sh
(
    set -eu
    python3 --version
    python3 -m pip --version
    scratch="$(mktemp -d)"
    trap 'rm -rf -- "$scratch"' EXIT
    python3 -m venv "$scratch/venv"
    "$scratch/venv/bin/python" -m pip --version
)
```

把工具加入 PATH：

```sh
export PATH="$HOME/.local/share/xg-go/bin:$HOME/.local/share/xg-server/bin:$HOME/.local/node/bin:$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
```

## 构建安装包

在源码根目录执行。输出目录中会生成两个 tar.gz、对应的 `.sha256` 和 `install.sh`，之后按[安装指南](install.md#安装)安装：

```sh
commit="$(git rev-parse HEAD)"
python3 orchestration/cli/distribution/build.py --commit "$commit" --output-dir "$HOME/xg-release"
```

输出目录中已有同名文件时要先移走。要复用编译缓存，把 `CARGO_TARGET_DIR` 设到源码之外的目录。

在 macOS 上运行仓库测试时，先执行 `export TMPDIR="$(cd "$TMPDIR" && pwd -P)"`。系统默认的临时目录经过 `/var` 符号链接，部署和工作区测试要求路径中的目录都是真实目录。

## 准备 xiaoO 预览构建

xiaoO 解题和 xiaoO 托管会话需要 xiaoO 的 ACP 预览构建。在检出到下面提交的 xiaoO 源码目录中执行：

```sh
XIAOO_PREVIEW_COMMIT=9218f67e6bf83ddb30c49a2b5a88cb5f564c6969
test "$(git rev-parse HEAD)" = "$XIAOO_PREVIEW_COMMIT" &&
XIAOO_RELEASE_VERSION=0.1.0-acp.preview XIAOO_BUILD_COMMIT="$XIAOO_PREVIEW_COMMIT" \
    cargo build --locked -p xiaoo-endside --bin xiaoo &&
XIAOO_TARGET_DIR="$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')" &&
install -Dm755 "$XIAOO_TARGET_DIR/debug/xiaoo" "$HOME/.local/bin/xiaoo" &&
xiaoo --version &&
xiaoo --version --verbose
```

版本应为 `0.1.0-acp.preview`。用 `command -v xiaoo` 取得绝对路径，填入 xg-go 配置的 `solver_agent.executable`（见[配置参考](configuration.md#后端)）或 xg-server 的 `XGOVERNOR_XIAOO_ACP`。

## Cargo 镜像下载超时

仓库默认从 Cargo 镜像下载依赖。下载反复超时时，可以用下面的函数临时改用 crates.io，它只对所包装的那条命令生效，不修改仓库文件。函数假定 `.cargo/config.toml` 中的替换源名称为 `mirror`，名称不同时请相应修改。

```sh
with_crates_io() (
    set -eu
    CRATES_IO_CARGO="$(command -v cargo)"
    CRATES_IO_SOURCE=mirror
    export CRATES_IO_CARGO CRATES_IO_SOURCE
    shim="$(mktemp -d)"
    trap 'rm -rf -- "$shim"' EXIT
    cat > "$shim/cargo" <<'SH'
#!/bin/sh
exec "$CRATES_IO_CARGO" --config 'registries.crates-io.protocol="git"' \
    --config "source.$CRATES_IO_SOURCE.registry=\"sparse+https://index.crates.io/\"" "$@"
SH
    chmod +x "$shim/cargo"
    PATH="$shim:$PATH" "$@"
)
```

使用时在命令前加函数名，例如 `with_crates_io python3 orchestration/cli/distribution/build.py …` 或 `with_crates_io cargo build …`。
