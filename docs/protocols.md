# 协议总览

执行平台的三份契约分别定义环境管理、工作区操作和 Agent 运行时接口。

- [沙箱控制面](../platform/contracts/sandbox/)（`platform-contracts-sandbox`）负责实例创建、加载、暂停、删除、查询和快照能力声明。
- [工作区操作面](../platform/contracts/operation/)（`platform-contracts-operation`）提供命令执行、文件读写、搜索和导出等操作。
- [Agent 运行时](../platform/contracts/agent/)（`platform-contracts-agent`）定义启动、回合、交互、取消和状态传递接口。运行时通过操作面访问工作区。

[协议边界](protocol_boundaries.md)说明各层如何协作。算法使用的执行接口见[编排契约](../orchestration/contract/README.md)。
