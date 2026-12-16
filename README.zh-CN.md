# xGovernor

[English](README.md)

给 `xg-go` 一个编程任务，它可以让编程助手（Agent）同时试几种改法。它用自带的搜索算法（MCTS）比较各个方案的得分，把选中的补丁和运行记录交给你检查。

## 快速开始

Agent 能以你的权限运行命令和访问网络，请只用你信任的代码。

1. [安装 `xg-go`](docs/install.md)，选择一个已配好模型的 Agent。
2. [运行问候示例](docs/install.md#第一次运行)，让 Agent 给问候语补上感叹号。

检查通过后，终端会显示下面这一行。

```text
ok
```

## 接下来

- [在自己的仓库里运行任务](docs/usage.md)或[查看运行回放](docs/viewer.md)
- [调整配置](docs/configuration.md)
- [部署 `xg-server`](docs/deploy.md)
- [从源码构建](docs/build.md)

## 项目结构

- [执行平台](platform/README.md) 为 Agent 和工具提供运行环境。
- [编排](orchestration/README.md) 用搜索算法安排任务，记录运行过程。
- [会话服务](session/server/README.md) 用 `xg-server` 管理会话，托管用户发起的任务。

## 许可证

[木兰宽松许可证，第 2 版](License/LICENSE)
