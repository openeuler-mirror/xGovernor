# xGovernor

[English](README.md)

xGovernor 的编排层 xg-go 使用可选算法协调多个 Agent 和分支，在隔离环境中解决代码任务，交付补丁和运行记录供审阅。安装包随附 MCTS 算法。

## 组件

| 模块组 | 职责 |
| --- | --- |
| [执行平台](platform/README.md) | 为两个产品提供共用的执行环境、操作、检查点和 Agent 适配器。 |
| [编排](orchestration/README.md) | 提供运行管理、算法、任务，以及 xg-go 的 CLI、MCP 服务、插件、Skill 和[回放查看器](docs/viewer.md)。 |
| [会话服务](session/server/README.md) | xg-server 提供 HTTP/SSE 会话，并使用同机安装的 xg-go 托管运行。 |

```mermaid
flowchart TD
    Agent[OpenCode、xiaoO] --> Go[xg-go]
    Shell[命令行] --> Go
    Client[HTTP 或 MCP 客户端] --> Server[xg-server]
    Server --> Go
    Server --> Platform[共用执行平台]
    Go --> Platform
```

## 快速开始

1. 参照[安装指南](docs/install.md)安装 xg-go，配置解题 Agent 与 E2B 凭据，并运行问候示例以验证安装。
2. 如需在服务端集中托管和管理多个 Agent，参照[部署与运维](docs/deploy.md)安装并部署 xg-server。

## 文档

- [安装指南](docs/install.md)：安装、配置、第一次运行、在 Agent 中使用
- [使用指南](docs/usage.md)：命令、插件、结果与回放、已知限制
- [配置参考](docs/configuration.md)
- [部署与运维](docs/deploy.md)：xg-server、卸载核对、实验后端
- [从源码构建](docs/build.md)
- 开发者文档
  [协议](docs/protocols.md)、[协议边界](docs/protocol_boundaries.md)、[依赖](docs/transitional_dependencies.md)和[会话 HTTP API](session/docs/http_api.md)

## 许可证

[木兰宽松许可证，第 2 版](License/LICENSE)。
