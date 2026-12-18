# 从源码构建

## 准备

在 Linux（`x86_64` 或 `aarch64`）上构建。先装好这些工具。

- Git、C 编译工具链和 glibc 开发头文件。
- [Rust](https://rust-lang.org/tools/install/) 1.90 或更高版本，含 Cargo。
- [Node.js](https://nodejs.org/en/download) 22.19 或更高版本，含 npm。
- [CPython](https://docs.python.org/zh-cn/3.14/using/unix.html) 3.11–3.14，含 `pip` 和 `venv`。运行依赖见[安装前检查](install.md#安装前检查)。

构建时要能从 Cargo、npm 和 Python 软件源下载依赖。

## 构建安装包

1. 在 xGovernor 仓库根目录运行下面的命令。脚本默认打包当前提交（`HEAD`）。要把自己的修改打进包里，先提交这些修改。

   ```bash
   python3 orchestration/cli/distribution/build.py --output-dir "$HOME/xg-release"
   ```

   构建成功后，终端会列出 `~/xg-release` 下的三个文件。以 `x86_64` 上的 `0.1.0` 版为例。

   ```text
   /home/lin/xg-release/xg-go-0.1.0-linux-x86_64.tar.gz
   /home/lin/xg-release/xg-go-0.1.0-linux-x86_64.tar.gz.sha256
   /home/lin/xg-release/install.sh
   ```

2. 按安装指南[准备入口 Agent](install.md#准备入口-agent)。

3. 用刚生成的安装包安装 `xg-go`。安装脚本会先核对包的 SHA-256。

   ```bash
   sh "$HOME/xg-release/install.sh" --from "$HOME/xg-release"
   ```

   按提示选择 Agent。首次安装成功且没有警告时，最后一行会显示安装的版本。

   ```text
   Installed xg-go 0.1.0.
   ```

   如果安装器提示设置 `PATH`，先按提示操作。

4. 跟着安装指南[运行问候示例](install.md#第一次运行)。

## 在另一台机器上安装

目标机也要运行 Linux，CPU 架构要相同，glibc 要兼容。

在构建机和目标机上分别运行下面的命令。目标机的 glibc 版本不低于构建机即可。

```bash
getconf GNU_LIBC_VERSION
```

会看到类似这样的输出。

```text
glibc 2.38
```

两台机器上的 `python3` 主、次版本要一致。例如，构建时用 Python 3.12，目标机也要装 Python 3.12 和对应的 `venv`。

把同一次构建生成的 `install.sh`、`xg-go` 压缩包和对应的 `.sha256` 文件放在目标机的 `~/xg-release` 下，再从[构建安装包](#构建安装包)的第 2 步继续。

## 构建失败怎么办？

### 输出目录里已有同名文件

把 `--output-dir` 改成一个新目录再试。安装时，脚本路径和 `--from` 也要改用新目录。

### 提示打包脚本与提交不一致

检查 `orchestration/cli/distribution/` 下的 `build.py` 和 `install.py`。这两个文件的内容必须和要打包的提交一致。

### Cargo 镜像下载超时

如果下载依赖反复超时，先检查能否访问[仓库配置的镜像](../.cargo/config.toml)。更换镜像的方法见 [Cargo 软件源配置](https://doc.rust-lang.org/cargo/reference/source-replacement.html)。

## 准备 xiaoO ACP

1. 在 xiaoO 源码目录里构建并安装 `xiaoo`。所用版本要支持 ACP 和用户模型配置。

   ```bash
   cargo build --locked -p xiaoo-endside --bin xiaoo &&
   XIAOO_TARGET_DIR="$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')" &&
   mkdir -p "$HOME/.local/bin" &&
   install -m 755 "$XIAOO_TARGET_DIR/debug/xiaoo" "$HOME/.local/bin/xiaoo"
   ```

2. 在 xiaoO 中配置模型和凭据。

用 xiaoO 解题时，把 `~/.local/bin` 加入 `PATH`，再按使用指南[选择 Agent](usage.md#选择-agent-和搜索范围)。

xGovernor 会检查 xiaoO 是否支持所需的 ACP 功能。缺少的功能会记在数据目录的 `xiaoo-acp.log` 里，默认路径是 `~/.xgovernor/xiaoo-acp.log`。
