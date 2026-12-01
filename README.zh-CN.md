# xGovernor

[English](README.md)

xGovernor 的编排层 xg-go 使用可选算法协调多个 Agent 和分支，在隔离环境中解决代码任务，交付补丁和运行记录供审阅。发行包目前随附 MCTS 算法。

## 组件

| 模块组 | 职责 |
| --- | --- |
| [执行平台](platform/README.md) | 为两个产品提供共用的执行环境、操作、检查点和 Agent 适配器。 |
| [编排](orchestration/README.md) | 提供运行管理、算法、任务，以及 xg-go 的 CLI、MCP 服务、插件、Skill 和回放查看器。 |
| [会话服务](session/server/README.md) | xg-server 提供 HTTP/SSE 会话，并使用同机安装的 xg-go 托管运行。 |

```mermaid
flowchart TD
    Agent[OpenCode、xiaoO、dsh] --> Go[xg-go]
    Shell[命令行] --> Go
    Client[HTTP 或 MCP 客户端] --> Server[xg-server]
    Server --> Go
    Server --> Platform[共用执行平台]
    Go --> Platform
```

xg-go 的 Linux 发行包包含私有 Python 环境和插件资源。xg-server 与 Pi worker 单独构建。需要 Docker 镜像或 E2B 模板的任务须另行准备这些环境。

## 现状

- xGovernor 处于预览阶段，支持 Linux x86_64 和 aarch64。目前从源码构建可安装的发行包，RPM 包将在后续提供。
- 已验证 CLI、本机 MCP 以及 OpenCode、xiaoO、dsh 的入口集成。xg-server 提供 HTTP MCP，并接受会话中的 `/xg-go` 命令。会话命令已在 E2B 上使用 Pi 验证。会话客户端通过 `ext.xg_go` 提交运行配置。
- 已验证使用 OpenCode 在 E2B 和 Docker 中执行，也已在提供外层隔离的宿主中验证 worktree 执行。发行包中的 xg-go CLI 可配置 E2B 和 Docker，默认使用 OpenCode 解题，也可选 xiaoO ACP 预览版。xg-server 可同时托管 Pi 和 xiaoO 会话。
- 生产环境请使用 E2B。Docker 和 worktree 属于实验功能，中断后可能需要人工清理。支持的能力、部署限制和已知缺陷见[实验后端](docs/install.md#实验后端)。
- 任务模式包括通用代码任务、SWE-bench 和 DeepSWE。可选的 ZSoft 模式需要另行提供外部任务包，见[配置参考](docs/configuration.md#任务和镜像)。

## 快速开始

按[安装指南](docs/install.md)构建和安装 xg-go，配置模型与 E2B 凭据，运行问候函数示例。先在查看器审阅结果，再应用补丁。

## 文档

- [安装与服务部署](docs/install.md)
- [CLI、MCP、插件与运行结果](docs/usage.md)
- [配置和凭据](docs/configuration.md)
- 开发者文档
  [协议](docs/protocols.md)、[协议边界](docs/protocol_boundaries.md)、[依赖](docs/transitional_dependencies.md)和[会话 HTTP API](session/docs/http_api.md)

## 许可证

[木兰宽松许可证，第 2 版](License/LICENSE)。
