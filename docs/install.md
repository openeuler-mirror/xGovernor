# 安装 xGovernor

## 环境要求

在 x86_64 或 aarch64 的 Linux 主机上构建，使用 glibc。安装之前准备：

- Bash、`/bin/sh` 和 GNU coreutils。指南用到的 coreutils 命令包括 `cat`、`chmod`、`cp`、`env`、`id`、`install`、`mkdir`、`mktemp`、`mv`、`rm`、`rmdir`、`sha256sum`、`timeout` 和 `uname`。入口 Agent 的脚本使用 `/usr/bin/env` 定位解释器。
- Git、curl、CA 证书、GNU tar、`xz`（解包 Node.js）和 `gzip`（解包 xg-go）。运行 `gzip --version` 确认解包工具可用。
- C 工具链（含编译器 `cc`、汇编器 `as`、链接器 `ld`、归档工具 `ar` 和 glibc 开发头文件），以及 Python 3.11 或更新版本（`python3`，含 pip 和可创建带 pip 的 venv）。

下载工具链和入口 Agent 时需要访问 `static.rust-lang.org`、`nodejs.org` 和 npm 注册表 `registry.npmjs.org`。构建时还需要访问 Cargo 和 Python 依赖源。发行包与构建主机的架构、glibc 和 Python 主次版本匹配，解包安装可离线完成。

按使用方式另准备相应工具：

- 执行示例补丁的断言时准备 Bubblewrap（`bwrap`）、系统 Python（`/usr/bin/python3`）和可用的 Linux 用户命名空间。若系统拒绝建立命名空间，停在补丁审阅步骤。
- [部署 xg-server](#部署-xg-server) 时，systemd 用户服务需要 `systemctl` 和可用的用户实例。查看日志用 `journalctl`，设置退出登录后继续运行用 `loginctl`。前台启动无需这些 systemd 工具。
- [安装平台插件](#安装平台插件) 时先准备对应的入口 Agent。OpenCode、Pi 和 xiaoO 的准备方式见下文。使用 dsh 时按所选入口准备。
- 使用 Docker 后端时准备 Docker CLI（`docker`）和可访问的 daemon。异机回放若使用 SSH 转发，在客户端准备 `ssh`。

以下 Rust、Node.js 和 xGovernor 安装都在用户目录内完成，无需 root。先在当前 shell 执行这一行，并把同一行加入实际使用的启动文件（如 Bash 交互 shell 的 `~/.bashrc` 或登录 shell 的 `~/.profile`）。从桌面或服务启动的入口 Agent 也需要能找到这些程序。

```sh
export PATH="$HOME/.local/share/xg-go/bin:$HOME/.local/node/bin:$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
```

### 安装 Rust 和 Cargo

用 `rustc --version` 和 `cargo --version` 检查当前工具链。两条命令都能运行且版本至少为 1.90 时可跳过安装。下面的命令下载 Rust 官方发布的 rustup-init 1.28.2，使用命令中固定的 SHA-256 校验后安装工作区验证过的 1.90.0 最小工具链，并把它设为默认工具链。rustup 使用默认的 `~/.cargo` 和 `~/.rustup`，前面的 PATH 设置已包含 `~/.cargo/bin`。[Rustup 手动安装](https://rust-lang.github.io/rustup/installation/other.html#manual-installation)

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

预期输出为 `cargo 1.90.0 (840b83a10 2025-07-30)`。

### 安装 Node.js 和 npm

用 `node --version` 和 `npm --version` 检查。如 Node.js 已达到 22.19.0 且 npm 可用，可跳过这一步。下例使用官方 Linux 二进制包 Node.js 22.23.3 LTS，包含 npm。命令使用固定的 SHA-256 校验当前架构对应的归档，再解到 `~/.local/node`。如果该目录已有安装，请先保留或移走原目录，再执行安装。[Node.js 22.23.3 LTS 发布说明](https://nodejs.org/en/blog/release/v22.23.3)

```sh
(
    set -eu
    case "$(uname -m)" in
        x86_64)
            arch=x64
            sha256=df450af89261115ef9f9e3830c3eeb2cc9213b63c720b1af623cb5dcbe2e02de
            ;;
        aarch64)
            arch=arm64
            sha256=a44aeb94849a299b22df10b9e622ec2f605c2183501bc40590705131de7c740f
            ;;
        *) printf '%s\n' '仅支持 Linux x86_64 和 aarch64。' >&2; exit 1 ;;
    esac
    mkdir -p "$HOME/.local"
    dest="$HOME/.local/node"
    if [ -e "$dest" ] || [ -L "$dest" ]; then
        printf '安装目标 %s 已存在，请先移走该路径。\n' "$dest" >&2
        exit 1
    fi
    scratch="$(mktemp -d "$HOME/.local/.node-install.XXXXXXXX")"
    trap 'rm -rf -- "$scratch"' EXIT
    cd "$scratch"
    base=https://nodejs.org/dist/v22.23.3
    archive="node-v22.23.3-linux-$arch.tar.xz"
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
    node --version
    npm --version
)
```

预期输出依次为 `v22.23.3` 和 `10.9.9`。归档和校验文件会在安装命令退出时删除。

### 检查 Python 构建环境

构建与安装分别需要系统 Python 的 pip 和可创建带 pip 的 venv。执行下列命令检查两者。若缺少支持，请先补齐宿主软件包，例如 Debian 的 `python3-pip` 和 `python3-venv`。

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

问候示例需要 OpenCode 或 xiaoO、OpenAI 兼容模型服务和可使用 `base` 模板的 E2B 账户。部署 Pi 会话时还需 Pi CLI 和 `pi-worker`。回放查看器只需浏览器。

### 安装 OpenCode 和 Pi

在运行 xg-go worker 的主机上安装 OpenCode 2.3.0。部署 Pi 会话时，在同一主机安装 Pi 1.2.0。以下使用 npm 公共注册表。

```sh
REGISTRY=https://registry.npmjs.org
OPENCODE_PACKAGE=@opencode/cli@2.3.0
test "$(npm view --registry "$REGISTRY" "$OPENCODE_PACKAGE" dist.integrity)" = \
  'sha512-Q5RV8jLJ4O8bY2O8X2hkBOkgPf6+nDB9MEkz/Q/Cc4Ojd2SwUFFzEd1LzgNGKiXiS7g/9+/X4eqhrxY60fLMOQ==' &&
npm install --global --prefix "$HOME/.local" --registry "$REGISTRY" "$OPENCODE_PACKAGE" &&
opencode --version
```

版本命令应显示 `opencode v2.3.0`。OpenCode 安装时按主机平台选择原生程序。[OpenCode 2.3.0 发布页](https://github.com/anomalyco/opencode/releases/tag/v2.3.0)

```sh
PI_PACKAGE=@earendil-works/pi-coding-agent@1.2.0
test "$(npm view --registry "$REGISTRY" "$PI_PACKAGE" dist.integrity)" = \
  'sha512-h/4WaVWv1VlCaY8x8qEN5U+7jbF/e7+Ck6moPeEOFn5juMTWwNAXjwgYM7gRgbBYh8Zppwt6qWvJDzNTf4GNEQ==' &&
npm install --global --prefix "$HOME/.local" --registry "$REGISTRY" "$PI_PACKAGE" &&
pi --version
```

版本命令应显示 `1.2.0`。上面的比较核对了固定版本的注册表 SHA-512 值。npm 在解包时校验包完整性。[Pi 官方安装说明](https://pi.dev/)

### 准备 xiaoO 预览构建

xiaoO 解题和 xg-server 的 xiaoO 会话使用 ACP v1 预览构建。在含固定提交的 xiaoO 源码目录中，用目标 Linux 主机的 Rust 工具链构建 `xiaoo`。普通 xiaoO 插件也可使用同一程序。

```sh
XIAOO_PREVIEW_COMMIT=a7b3053379a13444e71f75084463ca489beaa6c4
test "$(git rev-parse HEAD)" = "$XIAOO_PREVIEW_COMMIT" &&
XIAOO_RELEASE_VERSION=0.1.0-acp.preview XIAOO_BUILD_COMMIT="$XIAOO_PREVIEW_COMMIT" \
    cargo build --locked -p xiaoo-endside --bin xiaoo &&
XIAOO_TARGET_DIR="$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')" &&
install -Dm755 "$XIAOO_TARGET_DIR/debug/xiaoo" "$HOME/.local/bin/xiaoo" &&
xiaoo --version &&
xiaoo --version --verbose
```

版本应为 `0.1.0-acp.preview`，详细输出应包含上述完整提交。用 `command -v xiaoo` 取得配置需要的路径。[适配器安装说明](../platform/agents/xiaoo/README.md)

#### Cargo 镜像下载超时

xiaoO 和 xGovernor 的镜像索引或依赖下载反复超时时，可在构建命令中临时使用 crates.io。查看当前源码中 `.cargo/config.toml` 的 `[source.crates-io]`。两仓的 `replace-with` 都指向 `mirror`，其地址由 `[source.mirror]` 的 `registry` 定义。若检出使用其他注册表源名称，将函数中的 `mirror` 换成实际名称。

下面的函数通过 Cargo 的 `--config` 覆盖当前命令及其子进程使用的镜像。内置 `crates-io` 源设为 Git 协议，避免 Cargo 将它与指向同一索引的 sparse 替换源判为重复定义。索引和依赖通过替换源 `sparse+https://index.crates.io/` 获取。仓库的 Cargo 配置和 `Cargo.lock` 保持原样。[Cargo 命令行配置覆盖](https://doc.rust-lang.org/cargo/reference/config.html#command-line-overrides) · [Cargo 源替换](https://doc.rust-lang.org/cargo/reference/source-replacement.html)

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

在同一 Bash 终端执行 xiaoO 预览构建时，只将上面的 `cargo build` 改为 `with_crates_io cargo build`。保留该命令前的版本变量、`--locked` 和后续安装命令。

## 构建与安装 xg-go

从 Git 检出后的源码根目录构建。可用 `git rev-parse --show-toplevel` 核对当前位置。默认使用 Cargo 的 `release` 配置。实测 Linux x86_64 的 Rust release 编译耗时约 3 至 7 分钟，打包还需下载和构建 Python wheels。一次构建环境盘点中，Cargo 构建缓存约占 7.4 GiB。建议预留至少 15 GiB 给依赖、编译产物、归档和解包，另为运行记录预留空间。

```sh
python3 orchestration/cli/distribution/build.py --output "$HOME/xg-go-linux-$(uname -m).tar.gz"
mkdir -p "$HOME/xg-go-download"
tar -xzf "$HOME/xg-go-linux-$(uname -m).tar.gz" -C "$HOME/xg-go-download"
python3 "$HOME/xg-go-download/xg-go/install.py"
xg-go --help
```

如需绕过超时的镜像，先按 [Cargo 镜像下载超时](#cargo-镜像下载超时)定义函数，再将打包命令的开头换成 `with_crates_io python3 orchestration/cli/distribution/build.py`。打包脚本启动的 Cargo 进程会使用相同配置，后续安装命令照常执行。

目标归档若已存在，构建脚本会拒绝覆盖。安装前缀、配置文件和凭据目录必须是新路径。安装器输出安装路径和配置路径。默认安装到 `~/.local/share/xg-go`，配置写入 `~/.config/xg-go/config.json`。新终端通过[环境要求](#环境要求)中的 PATH 设置找到命令。

安装器的 `--prefix` 和 `--config` 可指定新路径。使用非默认配置时，CLI 要带 `--config`，平台插件默认使用用户目录中的配置。

## 配置凭据

编辑 `~/.config/xg-go/config.json` 中的 `models.solver`，将 `api_base` 改为实际的 OpenAI 兼容端点（例如 `https://models.example.invalid/v1` 或 `http://127.0.0.1:8000/v1`），将 `model` 改为端点提供的模型名。选择 OpenCode 解题时，安装器会把 PATH 中的 OpenCode 绝对路径写入 `backends[0].e2b.opencode_executable`。如果安装时尚未找到 OpenCode，安装器会保留示例值 `/usr/local/bin/opencode` 并输出修改命令。安装 OpenCode 后，可执行以下命令更新默认配置。

```sh
opencode="$(command -v opencode)" && python3 - "$opencode" <<'PY'
import json
from pathlib import Path
import sys

p = Path.home() / ".config/xg-go/config.json"
config = json.loads(p.read_text())
for backend in config["backends"]:
    if "e2b" in backend:
        backend["e2b"]["opencode_executable"] = str(Path(sys.argv[1]).absolute())
p.write_text(json.dumps(config, indent=2) + "\n")
PY
```

选择 xiaoO 解题时，按[配置参考](configuration.md#后端)在 `backends[].e2b` 中设置 `solver_agent.kind` 为 `xiaoo`，并将 `solver_agent.executable` 设为预览程序的绝对路径。安装器找不到 OpenCode 时的提示适用于缺省路径。xiaoO 路径配置完成后继续使用同一份问候示例和 E2B 凭据。

凭据目录的权限为 `0700`。用编辑器分别在 `credentials/solver.key`、`credentials/e2b.key` 中填一行相应的密钥，保持文件权限为 `0600`。凭据文件对组或其他用户可读时会拒绝读取，可用 `chmod 600` 修复。示例使用 solver，`reviewer.key` 可留空。配置中的 `file:` 保留安装器生成的绝对路径。这样 xiaoO 和 dsh 的 stdio 子进程无需继承密钥环境变量。负责执行的 worker 读取文件后会在进程环境中持有凭据副本。[配置参考](configuration.md)

安装器生成独立的工作区批准密钥，其绝对文件引用保存在 `workspace_approval_key_ref`。前台入口、HTTP MCP 与后台 worker 使用原部署的同一份密钥。升级安装缺少该字段时，由部署账户执行下列命令补齐。已有引用时复用现有密钥。

```sh
python3 - "$HOME/.config/xg-go/config.json" <<'PY'
import json
import os
from pathlib import Path
import secrets
import sys

config_path = Path(sys.argv[1]).resolve(strict=True)
config = json.loads(config_path.read_text())
if "workspace_approval_key_ref" not in config:
    directory = config_path.parent / "credentials"
    directory.mkdir(mode=0o700, exist_ok=True)
    directory.chmod(0o700)
    key = directory / "workspace-approval.key"
    with os.fdopen(os.open(key, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
        stream.write(secrets.token_hex(32) + "\n")
    config["workspace_approval_key_ref"] = "file:" + str(key)
    config_path.write_text(json.dumps(config, indent=2) + "\n")
PY
```

批准密钥必须是部署账户拥有的 `0600` 普通文件，缺失时无法批准上传。任何上传目标凭据内容变化，包括同一账户轮换，以及批准密钥轮换，都使旧批准失效。完成轮换后重新预览和确认。

默认问候示例使用 E2B。如果要试用 Docker，先准备可访问的 Docker socket 和包含任务 Git 仓库的本地镜像，再配置后端。见[实验后端](#实验后端)。

## 第一次运行

示例仓库包含一个少了感叹号的问候函数。下列命令创建独立 Git 仓库和获批请求。提交使用命令中指定的示例身份，无需预设 Git 全局用户名或邮箱。

```sh
EXAMPLES="$HOME/.local/share/xg-go/examples"
DEMO="$HOME/xg-go-greeting"
mkdir "$DEMO"
cp "$EXAMPLES"/generic/*.py "$DEMO/"
git -C "$DEMO" init
git -C "$DEMO" add greeting.py check_greeting.py
git -C "$DEMO" -c user.name=Example -c user.email=example@example.invalid commit -m "Add greeting example"

python3 - "$EXAMPLES/generic-request.json" "$DEMO" <<'PY'
import json
from pathlib import Path
import sys

request = json.loads(Path(sys.argv[1]).read_text())
demo = Path(sys.argv[2]).resolve()
request["code_source"]["path"] = str(demo)
(demo.parent / "greeting-request.json").write_text(json.dumps(request, indent=2) + "\n")
PY
```

示例批准 300,000 token 和 20 分钟，配置为一次迭代、一个候选、串行运行。若调整预算，同时修改 `config.budget` 与 `approval.budget`。

```sh
xg-go run -a mcts --request "$HOME/greeting-request.json"
```

核对上传清单再输入 `yes`，记下 `status` 为 `accepted` 的回执中的 `run_id`。在脚本中，先把标准输入重定向到 `/dev/null` 获取预览，核对后用 `--confirm-workspace` 传回预览中的 `workspace_approval.manifest_ref`。[上传确认](usage.md#本机工作区上传)

本机工作区上传只支持 E2B。预览时，未登记的嵌套 Git 仓库会按普通文件列出，大型的忽略目录可能提前耗尽清单限额。批准前核对清单。已放弃的预览文件暂不会自动到期清理。

```sh
xg-go status RUN_ID
xg-go result RUN_ID
xg-go export RUN_ID --output "$HOME/greeting-run.json"
xg-go view --port 8765
```

等待终态后再查询结果和导出。在私有终端前台运行查看器，原样打开终端打印的一次性 URL。选择该运行，在结果面板查看补丁，也可直接打开导出的 JSON。继续安装时请另开终端或用 Ctrl+C 停止查看器。异机访问可用 [SSH 端口转发](usage.md#结果导出与回放)。通用任务的补丁可能同时包含评分用的 `verify.sh`。默认运行目录中的补丁路径为 `~/.local/share/xg-go/runs/RUN_ID/selected.patch`。将 `RUN_ID` 换成实际 ID，先审阅补丁，再在临时克隆中应用产品代码改动并运行断言。保留原示例仓库，以便其他入口使用相同的未修复基线。

在 Bash 中定义并调用以下函数。它只接受对 `greeting.py` 的内容修改，将可信基线中的断言与候选产品文件暂存后交给 Bubblewrap。断言在无网络、空 HOME 和清空后的环境中运行，只有 Python 运行时与暂存文件的只读挂载。临时目录在退出时删除。

```sh
review_greeting_patch() (
    set -euo pipefail
    PATCH="$1"
    STRIP="$2"
    DEMO="$HOME/xg-go-greeting"
    REVIEW="$(mktemp -d)"
    trap 'rm -rf -- "$REVIEW"' EXIT
    mkdir "$REVIEW/files"
    git clone --local --no-hardlinks "$DEMO" "$REVIEW/repo"
    git -C "$REVIEW/repo" show HEAD:check_greeting.py > "$REVIEW/files/check_greeting.py"

    SUMMARY="$(git -C "$REVIEW/repo" apply "-p$STRIP" --include=greeting.py --summary "$PATCH")"
    if [ -n "$SUMMARY" ]; then
        printf '%s\n' '只接受对 greeting.py 的内容修改。' >&2
        exit 1
    fi
    git -C "$REVIEW/repo" apply "-p$STRIP" --index --include=greeting.py --check "$PATCH"
    git -C "$REVIEW/repo" apply "-p$STRIP" --index --include=greeting.py "$PATCH"
    CHANGED="$(git -C "$REVIEW/repo" diff --cached --no-renames --name-only)"
    test "$CHANGED" = greeting.py
    test -f "$REVIEW/repo/greeting.py" && test ! -L "$REVIEW/repo/greeting.py" || exit 1
    cp -- "$REVIEW/repo/greeting.py" "$REVIEW/files/greeting.py"

    timeout --kill-after=5s 60s bwrap \
        --unshare-all --unshare-user --new-session --die-with-parent --cap-drop ALL --clearenv \
        --ro-bind /usr/bin/python3 /usr/bin/python3 \
        --ro-bind /usr/lib /usr/lib --ro-bind-try /usr/lib64 /usr/lib64 \
        --ro-bind-try /lib /lib --ro-bind-try /lib64 /lib64 \
        --dev /dev --proc /proc --tmpfs /tmp --dir /tmp/home \
        --ro-bind "$REVIEW/files" /review --setenv HOME /tmp/home --chdir /review \
        /usr/bin/python3 -IB -c '
import runpy, sys
sys.path.insert(0, "/review")
runpy.run_path("/review/check_greeting.py", run_name="__main__")
' </dev/null
)

RUN_ID=YOUR_CLI_RUN_ID
review_greeting_patch "$HOME/.local/share/xg-go/runs/$RUN_ID/selected.patch" 1
```

SWE-bench 可使用[进阶请求样例](../orchestration/cli/examples/swebench-request.json)。将实例填入任务配置，准备含指定基线和依赖的离线镜像或 E2B 模板，并提供本机实例 JSON。[任务和镜像配置](configuration.md#任务和镜像)

## 安装平台插件

选择已有的入口 Agent，运行对应命令后重启该 Agent。

```sh
xg-go install --target opencode
xg-go install --target xiaoo
xg-go install --target dsh
```

xiaoO 插件合并 `~/.config/xiaoo/mcp.json` 的 stdio 入口并安装用户 Skill。可使用[预览构建](#准备-xiaoo-预览构建)，也可使用带这两个功能的上游版本（如 `v0.2.0`）。显式 MCP 配置或工作区 `.mcp.json` 优先，使用它们时请检查当前生效的配置中有 `xg-go`。

首次启动普通 xiaoO 前，在 `~/.config/xiaoo/config.toml` 配置对话模型。已有配置时，在原文件中核对或更新 `[llm]`，保留其他设置。下例使用 OpenAI 兼容服务，把模型名与端点换成实际值。

```toml
[llm]
provider = "openai-compatible"
model = "your-model"
api_base = "https://models.example.invalid/v1"
api_key_env = "XIAOO_LLM_API_KEY"
```

将对话模型凭据传给 xiaoO 进程。沿用问候示例的端点、模型和凭据时，在终端从现有的 `0600` 文件读取密钥并启动。配置文件只保存环境变量名。

```sh
(
    XIAOO_LLM_API_KEY="$(<"$HOME/.config/xg-go/credentials/solver.key")"
    export XIAOO_LLM_API_KEY
    exec xiaoo
)
```

进入普通界面后调用 xg-go Skill。

从终端运行 `opencode` 启动 OpenCode。若提示托管服务的端口已被占用，保留已有监听进程，用自己的账户和配置为 OpenCode 选一个空闲端口。以下用 Python 尝试绑定 `127.0.0.1`，只在绑定成功时设置端口。若检测失败，将 `49375` 改为另一个 1024 至 65535 之间的端口后重试。

```sh
OPENCODE_PORT=49375
python3 - "$OPENCODE_PORT" <<'PY' &&
import socket
import sys

port = int(sys.argv[1])
with socket.socket() as probe:
    try:
        probe.bind(("127.0.0.1", port))
    except OSError as error:
        sys.exit(f"OpenCode 端口 {port} 不可用，请换一个端口：{error}")
PY
opencode service set port "$OPENCODE_PORT" &&
opencode service get port
```

最后一条命令应输出所选端口。设置会保存到当前用户的 OpenCode 服务配置，并停止该配置管理的后台服务。再次运行 `opencode` 时会使用新端口。退出界面后，如需关闭这份配置管理的后台服务，可运行 `opencode service stop`。[OpenCode 服务配置](https://opencode.ai/docs/cli/web)

在入口 Agent 内配置可用的对话模型。OpenCode 可用 `/connect` 连接模型服务，再用 `/models` 选择模型。若使用自定义兼容端点，按 OpenCode 的 provider 配置说明设置。[OpenCode 模型配置](https://opencode.ai/docs/providers/)

在 Agent 中调用 xg-go Skill，提供同一示例的请求内容并使用新的 `start_key`。先让 Agent 展示上传预览，再明确确认上传。OpenCode 的工具名为 `xg-go_run_start` 等，xiaoO 和 dsh 为 `mcp__xg-go__run_start` 等。dsh 使用具备 MCP 和文件系统 Skill 的配置，例如 `headless`。[平台入口与参数](usage.md#平台插件与-skill)

## 部署 xg-server

### 1. 构建服务与配置环境

先完成 xg-go 安装和凭据配置，并保留[问候示例仓库](#第一次运行)与请求文件。先按[环境要求](#环境要求)安装 Pi 并保留统一的 PATH。以下命令在同一主机的源码根目录执行，`npm ci --omit=dev` 安装 Pi 桥接扩展的锁定运行依赖。

```sh
(cd platform/agents/pi/extension && npm ci --omit=dev)
cargo build --release --locked -p session-server -p platform-agent-pi --bin xg-server --bin pi-worker
TARGET_DIR="$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
install -Dm755 "$TARGET_DIR/release/xg-server" "$HOME/.local/bin/xg-server"
install -Dm755 "$TARGET_DIR/release/pi-worker" "$HOME/.local/bin/pi-worker"
DOCKER_BOOTSTRAP_DIR="$HOME/.local/share/xgovernor/docker-bootstrap"
install -Dm644 platform/sandbox/src/docker/image/bootstrap.py "$DOCKER_BOOTSTRAP_DIR/bootstrap.py"
install -Dm644 platform/sandbox/src/docker/image/helper.py "$DOCKER_BOOTSTRAP_DIR/helper.py"
PI_EXTENSION_DIR="$HOME/.local/share/xg-server/pi-extension"
install -d -m755 "$PI_EXTENSION_DIR"
cp -R platform/agents/pi/extension/. "$PI_EXTENSION_DIR/"
```

遇到镜像下载超时时，按 [Cargo 镜像下载超时](#cargo-镜像下载超时)定义函数，将上面的 `cargo build` 改为 `with_crates_io cargo build`，并保留其余参数和命令。

将 `XGOVERNOR_PI_EXTENSION_DIR` 指向部署账户维护的扩展目录。Pi 启动与探测都从该目录加载桥接内容，探测脚本 `probe.ts` 和扩展 `index.ts` 必须在同一目录。客户端和沙箱不能修改该目录。会话服务不提供 local 后端。

为 Pi 或 xiaoO 会话准备一个已授权的 E2B 模板，在其工作区中预置问候示例的 `repo/greeting.py` 和 `repo/check_greeting.py`。两个文件与安装包内的问候示例基线一致。填写逗号分隔的模板允许列表，首项选择问候模板。[会话部署说明](../session/docs/http_api.md)

下列命令创建 `0600` 的 `server.env` 和会话模型清单，将 xg-go 的 `models.solver.api_base` 和 `credential_ref` 原样复制到会话清单的 `solver` 条目。两处沿用相同的 HTTP(S) 端点写法。会话清单的端点不得包含用户信息、查询参数或片段。使用非回环 HTTP 端点时，xg-server 在启动日志中按条目名告警。可分别更新会话清单和 `config.json`。Pi 和 xiaoO 会话读取前者，CLI 和服务代办的 xg-go 运行（包括 HTTP MCP 和 `/xg-go`）读取后者。

令牌不含空白，所有已认证客户端共享一个服务身份。服务绑定 loopback 的 8787 端口，换端口时同步修改客户端地址。异机访问使用 HTTPS 反向代理。

```sh
SERVER_ENV="$HOME/.config/xg-server/server.env"
DEMO="$HOME/xg-go-greeting"
read -r -p 'E2B template allowlist: ' E2B_TEMPLATES &&
python3 - "$SERVER_ENV" "$DEMO" "$(command -v pi)" "$PI_EXTENSION_DIR" "$E2B_TEMPLATES" "$(command -v node)" <<'PY'
import json
import os
from pathlib import Path
import re
import secrets
import sys

target, demo, pi, extension = (Path(value) for value in sys.argv[1:5])
templates = [name.strip() for name in sys.argv[5].split(",")]
if len(set(templates)) != len(templates) or any(
    not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", name) for name in templates
):
    sys.exit("Enter a comma-separated list of unique E2B template names.")
home = Path.home()
config_path = home / ".config/xg-go/config.json"
models_path = target.with_name("session-models.json")
solver = json.loads(config_path.read_text())["models"]["solver"]
models = {"schema": 1, "models": {"solver": {
    "revision": 1, "provider": "openai", "model": solver["model"], "api": "openai-completions",
    "api_base": solver["api_base"], "credential_ref": solver["credential_ref"],
    "capabilities": {"input": ["text"]},
}}}
values = {
    "XGOVERNOR_BEARER_TOKEN": secrets.token_urlsafe(32),
    "XGOVERNOR_BIND_ADDR": "127.0.0.1:8787",
    "XGOVERNOR_DATA_DIR": str(home / ".xgovernor"),
    "XG_GO_WORKSPACE_ROOTS": str(demo.resolve(strict=True)),
    "XG_GO_CONFIG": str(config_path),
    "XG_GO_EXECUTABLE": str(home / ".local/share/xg-go/bin/xg-go"),
    "XGOVERNOR_PI_WORKER": str(home / ".local/bin/pi-worker"),
    "XGOVERNOR_PI_EXECUTABLE": str(pi.resolve(strict=True)),
    "XGOVERNOR_PI_EXTENSION_DIR": str(extension.resolve(strict=True)),
    "XGOVERNOR_PI_NODE": str(Path(sys.argv[6]).resolve(strict=True)),
    "XGOVERNOR_SESSION_MODELS": str(models_path),
    "XGOVERNOR_E2B_TEMPLATES": ",".join(templates),
    "E2B_API_URL": "https://api.e2b.app",
    "E2B_DOMAIN": "e2b.app",
    "E2B_API_KEY": (config_path.parent / "credentials/e2b.key").read_text().strip(),
    "PATH": os.environ["PATH"],
}
if not all(values.values()) or not pi.is_file() or not (extension / "probe.ts").is_file():
    sys.exit("Set the template, fill in the credential files and install Pi and its extension.")
if any("\n" in value or "\r" in value for value in values.values()):
    sys.exit("Environment values must be single lines.")

def quoted(value):
    return '"' + "".join("\\" + c if c in '\\"$`' else c for c in value) + '"'

target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
if target.exists() or models_path.exists():
    sys.exit("Reuse the existing deployment files or update them explicitly.")
with os.fdopen(os.open(models_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
    json.dump(models, output, indent=2)
    output.write("\n")
with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
    for name, value in values.items():
        output.write(f"{name}={quoted(value)}\n")
print(f"Created {target}")
PY
```

HTTP MCP 在服务主机上读取本机工作区。示例只允许上传 `$DEMO` 之下的工作区，调用者提交的绝对路径须在服务主机上可见。CLI 与服务共用同一 E2B 部署时，清扫也应使用与服务一致的 `XGOVERNOR_DATA_DIR` 和账号。

#### 可选：配置 Docker 会话

本节用于实验环境。先阅读[实验后端](#实验后端)，再在启动服务前执行。为部署账户准备可访问的 Docker daemon 和预配置的工具镜像。以下示例使用本地 socket `/var/run/docker.sock`，在模板中固定镜像 ID、离线网络和容器内的 `/workspace` 工作目录。预配置镜像使用 `bootstrap: false`。

```sh
read -r -p 'Docker 工具镜像（本地名称或 ID）：' DOCKER_IMAGE &&
DOCKER_IMAGE_ID="$(docker --host unix:///var/run/docker.sock image inspect --format '{{.Id}}' -- "$DOCKER_IMAGE")" &&
python3 - "$HOME/.config/xg-server/server.env" "$DOCKER_IMAGE_ID" <<'PY'
import json
import os
from pathlib import Path
import re
import sys

server_env = Path(sys.argv[1]).resolve(strict=True)
image = sys.argv[2]
if not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
    sys.exit("请选择本地 Docker daemon 中的一张镜像。")
if not server_env.is_file() or server_env.stat().st_mode & 0o777 != 0o600:
    sys.exit("请先创建权限为 0600 的 server.env。")
templates_path = server_env.with_name("docker-templates.json")
templates = {"schema": 1, "templates": {"coding-offline": {
    "image": image, "network_mode": "none", "workspace_root": "/workspace", "bootstrap": False,
}}}
with os.fdopen(os.open(templates_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
    json.dump(templates, output, indent=2)
    output.write("\n")
path = "".join("\\" + c if c in '\\"$`' else c for c in str(templates_path))
with server_env.open("a") as output:
    output.write(f'XGOVERNOR_DOCKER_TEMPLATES="{path}"\n')
    output.write('XGOVERNOR_DOCKER_SOCKET="/var/run/docker.sock"\n')
print(f"Created {templates_path}")
PY
```

已有模板文件时直接维护该文件。按[打开 Docker 会话](usage.md#打开-docker-会话)请求 `coding-offline` 和 `solver`。需要初始化时，由部署方在清单中设置 `bootstrap: true`。provider 使用随发行包安装的初始化程序，镜像需提供 Python 3.11 或更高版本。若服务部署使用了其他安装目录，通过 `XGOVERNOR_DOCKER_BOOTSTRAP_DIR` 设置其绝对路径。问候示例仍使用 E2B 模板。[Docker 会话模板](configuration.md#docker-会话模板)

### 2. 启动并检查服务

使用 systemd 用户服务前，可运行 `systemctl --user show-environment >/dev/null` 检查当前账户的用户实例。若未启动或不可用，请用下文的前台方式。用户实例可用时，创建单元并启动。

```sh
mkdir -p "$HOME/.config/systemd/user"
cat > "$HOME/.config/systemd/user/xg-server.service" <<'UNIT'
[Unit]
Description=xGovernor session service
After=network.target

[Service]
EnvironmentFile=%h/.config/xg-server/server.env
ExecStart=%h/.local/bin/xg-server
Restart=on-failure

[Install]
WantedBy=default.target
UNIT
systemctl --user daemon-reload
systemctl --user start xg-server
```

如需随系统启动并在退出登录后保持服务运行，经系统授权执行 `loginctl enable-linger "$(id -un)"`，再执行 `systemctl --user enable xg-server.service`。

也可在一个单独的终端中前台启动，用 Ctrl+C 停止。两种方式任选其一。

```sh
(
    set -a
    . "$HOME/.config/xg-server/server.env"
    set +a
    exec "$HOME/.local/bin/xg-server"
)
```

在 Bash 客户端终端中检查服务。只在子 shell 内读取令牌，用 Bash 内建的 `printf` 把请求头通过标准输入交给 `curl`。令牌不会进入客户端 shell 环境或进程参数。

```sh
XG_SERVER_URL=http://127.0.0.1:8787
(
    . "$HOME/.config/xg-server/server.env" &&
    printf 'Authorization: Bearer %s\n' "$XGOVERNOR_BEARER_TOKEN"
) | curl --fail --silent --show-error --header @- "$XG_SERVER_URL/api/v1/health" &&
    printf '\n'
```

预期响应为 `{"status":"ok"}`。systemd 用户服务日志可用 `journalctl --user -u xg-server` 查看。

### 3. 通过 HTTP MCP 运行问候示例

在设置了 `XG_SERVER_URL` 的客户端终端，从源码根目录运行[示例脚本](../session/server/examples/run_greeting.py)。脚本只依赖 Python 标准库。通过命令前缀把令牌交给该次脚本进程。

```sh
XG_SERVER_URL="$XG_SERVER_URL" XGOVERNOR_BEARER_TOKEN="$(
    . "$HOME/.config/xg-server/server.env" && printf '%s' "$XGOVERNOR_BEARER_TOKEN"
)" python3 session/server/examples/run_greeting.py mcp --request "$HOME/greeting-request.json"
```

1. 脚本连接 `/api/v1/mcp`，完成 MCP 初始化，以新启动键调用 `run_start`。
2. 服务返回 `workspace_confirmation_required`，脚本展示文件清单、上传目标和预算。核对后输入 `yes`。脚本用原启动键提交，附上返回的 `workspace_approval`。
3. 脚本输出 `run_id=…` 和状态变化，终态时通过 `run_result` 输出 JSON。有候选成功评估时，`result.artifacts` 会列出交付引用。默认配置下，在服务主机的 `~/.local/share/xg-go/runs/RUN_ID/selected.patch` 可查看选中的补丁。也可用 `xg-go export RUN_ID --output run.json` 导出记录供回放。

### 4. 在 Pi 会话中运行 /xg-go

使用 xiaoO 时，见 [xiaoO 托管会话](#xiaoo-托管会话)。

```sh
(
    . "$HOME/.config/xg-server/server.env" &&
    XG_SERVER_URL="$XG_SERVER_URL" XGOVERNOR_BEARER_TOKEN="$XGOVERNOR_BEARER_TOKEN" \
        python3 session/server/examples/run_greeting.py session \
        --request "$HOME/greeting-request.json" --model-profile solver \
        --template "${XGOVERNOR_E2B_TEMPLATES%%,*}"
)
```

1. 脚本调用 `/api/v1/sessions/open`，按名选择部署模型，在允许的 E2B 模板中创建带写者租约的 Pi 会话，输出 `runtime_id=…`。它定期调用 `/api/v1/sessions/heartbeat`，运行使用模板内预置的问候文件。
2. 脚本向 `/api/v1/sessions/turns` 提交 `/xg-go`。服务返回 `budget_confirmation_required`。核对脚本展示的预算后输入 `yes`。脚本使用相同的 `client_request_id` 和 `ext.xg_go.config`，在 `ext.xg_go.approval.budget` 附上相同预算。若服务返回 `preparing`，脚本保持心跳并重试相同请求。
3. 取得 `run_id=…` 后，脚本通过 `/api/v1/sessions/{runtime_id}/mcp` 查询状态和最终结果。它发送与租约一致的 `X-XGovernor-Client-Id`，并等待 `writeback.delivery.status` 变为 `delivered` 或 `undelivered`。脚本输出结果 JSON，随后调用 `/api/v1/sessions/close` 并输出 `session_status=closed`。会话关闭后仍可在服务主机的运行目录查看制品。

先检查结果，再应用补丁。将 `RUN_ID` 替换为会话运行 ID。只有运行完成、结果选中候选并且 `selected.patch` 存在时才继续。若 `stop_reason` 为 `no_candidates`，从[回放和限制字段](usage.md#结果导出与回放)排查。

会话补丁以工作区为根，文件头形如 `a/repo/greeting.py`。`-p2` 去掉 `a/` 或 `b/` 和 `repo/`。先审阅补丁，再使用[第一次运行](#第一次运行)中定义的函数。若另开了终端，先在该终端定义函数。

```sh
RUN_ID=YOUR_SESSION_RUN_ID
PATCH="$HOME/.local/share/xg-go/runs/$RUN_ID/selected.patch"
if xg-go result "$RUN_ID" | python3 -c '
import json, sys
reply = json.load(sys.stdin)
result = reply.get("result") or {}
sys.exit(not (
    reply["run"]["status"] == "completed"
    and result.get("stop_reason") not in (None, "no_candidates")
    and result.get("selected_candidate_id")
))
' && test -s "$PATCH"; then
    review_greeting_patch "$PATCH" 2
else
    printf '%s\n' '请检查运行结果及 selected.patch 是否已交付。' >&2
    false
fi
```

### xiaoO 托管会话

把 `XGOVERNOR_XIAOO_ACP` 设为预览程序的绝对路径，写入服务环境并重启 xg-server。用与 Pi 相同的认证方式向 `POST /api/v1/sessions/open` 发送以下请求，把 `template` 和 `llm.profile` 换成部署允许的值。

```json
{
  "runtime_kind": "xiaoo",
  "conversation_id": "greeting-xiaoo",
  "sender_id": "greeting-example",
  "lease": {"client_id": "greeting-xiaoo"},
  "template": "greeting",
  "llm": {"profile": "solver"},
  "ext": {"xiaoo": {"backend_id": "e2b"}}
}
```

拿到 `runtime_id` 后，向 `/api/v1/sessions/turns` 发送 `/xg-go <目标>`，按上面的步骤确认预算、查询结果和回写递送状态。会话文件系统快照提供运行的工作区，解题程序由 xg-go 的后端配置选择。

请求和回执定义见[会话 HTTP API](../session/docs/http_api.md#hosted-xg-go)。

## 实验后端

生产环境请使用 E2B。Docker 和 worktree 是实验功能，只用于能接受中断和人工清理的测试。

### Docker

每个分支使用独立容器。代码来自镜像内的 Git 仓库，本机工作区上传只支持 E2B。启用快照后，可以从同一镜像快照创建多个分支。恢复后重新启动进程。

使用本机 Linux Docker 和可信镜像。容器共享宿主内核。部署时在后端配置中固定网络策略。离线模式禁用容器网络。联网模式要求关闭宿主 Docker 网桥上的容器间通信。单次运行不能切换策略。

部署方需要自行定时运行[到期清扫脚本](../platform/sandbox/src/docker/README.md#resource-expiry)。xiaoO 解题在 Docker 上未经验证。

### worktree

worktree 仅供自行集成宿主的部署使用，发行版 xg-go 不装配该后端。只支持 Linux 与 Git，文件和命令在宿主上运行。需要隔离时，由部署方提供外层沙箱。

worktree 从固定 Git 提交创建运行私有的工作树。闲置分支可以保存工作树快照和 Agent 状态，再恢复到新的工作树。工作树快照只包含 Git 可记录的内容。未跟踪且被忽略的文件（如构建产物和虚拟环境）不会进入快照。有嵌套 Git 仓库或子模块时，快照会被拒绝。进程和环境变量不会随快照恢复。

worktree 目前不能使用 xiaoO 解题。启动时适配器会拒绝这一组合。

### 已知缺陷

- Docker 服务崩溃后可能残留容器、快照镜像或未结清的配额。恢复结果未知时，保留原运行记录，先核对实际容器和镜像，再决定是否重试。底层镜像仍被使用或身份无法核对时，留下资源。已配置模板的镜像缺失时，周期维护可能跳过其他容器。
- worktree 清扫需要原运行的账本、已过期的租约以及可核对的私有 Git 引用。崩溃或文件损坏后可能留下工作树及引用。保留原运行目录，确认没有活跃 worker 后再检查。无法确定归属时，保留交由管理员处理。
- 实验性的 Docker SWE-bench 批跑从服务安装前缀下的 `share/xgovernor/docker-bootstrap` 读取初始化辅助程序，也可通过 `XGOVERNOR_DOCKER_BOOTSTRAP_DIR` 指定包含两个可信脚本的绝对目录。使用源码构建的服务时，按[批跑配置](../tools/swebench/README.md#依赖与配置)准备该目录。真实镜像与模型的完整批跑需单独验证。

[检查 Docker 残留](../platform/sandbox/src/docker/README.md#known-issues)
· [检查 worktree 残留](../platform/sandbox/src/worktree/README.md#known-issues)

## 升级与卸载

先等待运行收尾，导出需要保留的记录和补丁。安装器要求目标为空，请用新路径安装并迁移已核对的配置，或卸载旧安装后再用原路径重装。切换前重启入口 Agent 和会话服务，确保它们使用同一版本的 xg-go。

### 清查旧会话和 checkpoint

1. 停止提交新请求，记下活跃会话、checkpoint 和对应后端资源的标识。会话列表最多显示 100 条，checkpoint 列表可分页。[会话 HTTP API](../session/docs/http_api.md)
2. 停止旧服务，以部署账户权限保存会话库、provider 账本、运行时状态、待处理操作记录和受保护的备份。在启动使用同一数据库的新服务前，完成会话、checkpoint、实例和待处理操作的归属清查。服务保留已隔离的记录，部署方可通过只读接口核对 provider 实例标识。
3. 根据部署记录和提供方的资源清单核实资源归属，用原账户或经核实的管理员权限清理旧资源。审查旧状态和备份中的端点、凭据引用和凭据副本。按归属撤销或轮换旧凭据和服务令牌，再建立新的部署清单。旧状态不用于生成新部署配置。
4. 轮换凭据或批准签发密钥后，对待提交的本机工作区重新预览和批准。

### 卸载

先停止接单。停止队列和定时提交，关闭入口 Agent，并在反向代理或其他客户端入口停止提交新的运行和会话。保持服务可用以关闭已有会话，等待本部署的运行进入终态。按[会话列表](usage.md#会话列表)确认活跃会话已排空，再停止 xg-server。前台服务用 Ctrl+C 停止；systemd 用户服务执行：

```sh
systemctl --user disable --now xg-server.service &&
rm -f -- "$HOME/.config/systemd/user/xg-server.service" &&
systemctl --user daemon-reload
```

用 `xg-go list --limit 100` 查运行，需要时用返回的 `next_cursor` 作为下一次 `--cursor` 的值。导出需要保留的运行，复制 `selected.patch` 等制品到安装前缀之外。将 `RUN_ID` 换成实际 ID。

```sh
xg-go export RUN_ID --output "$HOME/run-RUN_ID.json"
```

用原部署的账号、配置、运行目录与凭据清扫。下面的检查会逐页核对运行，并逐条检查 `reap` 的错误及 `cleanup.remaining`。有有效租约的运行可能被跳过。检查报错、回收未确认或后端仍有资源时，保留账本，按[取消与清理](usage.md#取消与清理)处理后重试。Docker 还需要[独立清扫和资源核对](usage.md#定期回收)。完成所用后端的核对后才确认删除。

`reap` 检查 xg-go 运行。旧会话或 checkpoint 有待清查时，继续保留服务的会话库和提供方账本。

```sh
unset XG_GO_CLEANUP_CONFIRMED
if python3 - "$HOME/.config/xg-go/config.json" <<'PY'
import json
import subprocess
import sys

def query(*args):
    return json.loads(subprocess.check_output(["xg-go", "--config", sys.argv[1], *args]))

runs = []
cursor = None
while True:
    args = ["list", "--limit", "100"]
    if cursor is not None:
        args.extend(["--cursor", cursor])
    page = query(*args)
    runs.extend(page["runs"])
    cursor = page["next_cursor"]
    if cursor is None:
        break

terminal = {"completed", "failed", "cancelled", "interrupted"}
for run in runs:
    if run["status"] not in terminal:
        sys.exit(f'运行尚未终止：{run["run_id"]} ({run["status"]})')

report = query("reap")
print(json.dumps(report, ensure_ascii=False, indent=2))
confirmed = set()
errors = []
for row in report["runs"]:
    receipt = row.get("cleanup")
    if row.get("error") or (receipt is not None and (
        receipt["status"] != "complete" or receipt["remaining"]
    )):
        errors.append(row["run_id"])
    elif receipt is not None:
        confirmed.add(row["run_id"])

for run in runs:
    run_id = run["run_id"]
    current = query("result", run_id)["run"]
    print(f'{run_id} backend={current["backend"]} cleanup={current["cleanup"]}')
    if current["cleanup"] != "complete" and run_id not in confirmed:
        errors.append(run_id)
if errors:
    sys.exit("保留账本。以下运行仍需核对：" + ", ".join(sorted(set(errors))))
PY
then
    if read -r -p '已核对实际后端，资源全部结清后输入 yes：' answer &&
        [ "$answer" = yes ]; then
        XG_GO_CLEANUP_CONFIRMED=yes
    else
        false
    fi
else
    false
fi
```

执行已安装插件对应的卸载命令。使用了自定义插件目录时，传入安装时的 `--config-dir`。

```sh
xg-go install --target opencode --uninstall
xg-go install --target xiaoo --uninstall
xg-go install --target dsh --uninstall
```

如果 `~/.xiaoo/skills/xg-go/` 是本次安装留下的空目录，可在插件卸载后删除。以下命令保留含其他内容的目录。

```sh
python3 - <<'PY'
from pathlib import Path

skill_dir = Path.home() / ".xiaoo/skills/xg-go"
if skill_dir.is_dir() and not skill_dir.is_symlink() and not any(skill_dir.iterdir()):
    skill_dir.rmdir()
PY
```

确认路径由此次部署独占。若使用了自定义配置、运行目录、`XGOVERNOR_DATA_DIR` 或安装前缀，将核对与删除命令中的默认路径替换成该部署的实际路径。在完成确认的同一 Bash 终端中删除安装、凭据和账本。Docker 初始化目录中的两个已安装脚本会被删除，目录为空时一并删除。

```sh
if [ "${XG_GO_CLEANUP_CONFIRMED:-}" = yes ]; then
    DOCKER_BOOTSTRAP_DIR="$HOME/.local/share/xgovernor/docker-bootstrap"
    rm -f -- "$HOME/.local/bin/xg-server" "$HOME/.local/bin/pi-worker" &&
    if [ -d "$DOCKER_BOOTSTRAP_DIR" ]; then
        rm -f -- "$DOCKER_BOOTSTRAP_DIR/bootstrap.py" "$DOCKER_BOOTSTRAP_DIR/helper.py" &&
        rmdir --ignore-fail-on-non-empty -- "$DOCKER_BOOTSTRAP_DIR"
    fi &&
    rm -f -- "$HOME/.config/xg-server/server.env" "$HOME/.config/xg-server/session-models.json" \
        "$HOME/.config/xg-server/docker-templates.json" &&
    rm -rf -- "$HOME/.xgovernor" "$HOME/.local/share/xg-server/pi-extension" \
        "$HOME/.local/share/xg-go" "$HOME/.config/xg-go" &&
    unset XG_GO_CLEANUP_CONFIRMED
else
    printf '%s\n' '请先核对所有运行与后端资源并确认回收结果。' >&2
    false
fi
```

从[环境要求](#环境要求)添加到 shell 启动文件的 PATH 行中移除 `$HOME/.local/share/xg-go/bin`。如果其他程序仍使用 Rust、Node.js 或 `~/.local/bin`，保留对应条目。

## 常见问题

- 凭据读取失败时，检查 `file:` 后的绝对路径、文件是否有内容、启动用户是否有权读取，以及凭据文件权限是否为 `0600`。
- E2B 提示额度不足时，核对部署和账户中的活跃沙箱。用 `xg-go status` 确认运行状态，等待已结束运行回收后再申请容量。
- Docker 会话要求有效的模型和 Docker 模板清单。省略模板清单时，xg-server 跳过 Docker 启动检查。若模板指定的镜像不可用，请在服务使用的 Docker daemon 上[构建或准备镜像](../platform/sandbox/src/docker/README.md)，在模板中填写可用名称或 ID 后重启服务。恢复轮询对持续的同一故障只提示一次。[Docker 部署参数](configuration.md#xg-server-环境变量)
- 模型端点无法连接或返回 HTTP 429 时，相应的 Agent 调用可能失败，运行仍会继续处理其他可用的分支。用 `xg-go result RUN_ID` 与回放中的失败事件确认是连接、超时还是限流。检查发起模型请求的主机能否访问端点，核对 `api_base`、模型名和凭据。遇到 429 时减少并发，按服务返回的 `Retry-After` 等待后再用新启动键重试已结束的运行。
- `result.stop_reason` 为 `no_candidates` 时，本次运行没有可交付的候选补丁。先看 `result.limitations` 中列出的失败原因，再在回放的节点与事件面板查看失败的 Author 或 Solver 节点及其 `turn_failed` 事件。若初始验证器生成失败，先解决该错误再重试。
- 查看器或服务端口被占用时，分别使用 `xg-go view --port N` 或 `XGOVERNOR_BIND_ADDR` 选择空闲的 loopback 端口。
