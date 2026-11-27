# 会话应用

`session-core` 从服务端身份和会话请求生成执行操作，经
[`platform-execution`](../../platform/execution/README.md) 绑定 Agent 与沙箱。它维护会话记录、
SQLite 持久化、请求幂等、会话租约校验及线协议投影。

会话以服务端的 owner reference 创建执行实例。执行层管理活动轮次、操作上下文和
租约表，运行回收与清扫循环。会话提供活跃记录的查询和关闭回调，并在终态事件
送达客户端之前持久化可恢复状态。

Checkpoint 由执行层按顺序导出 Agent 状态并获取环境快照。会话应用记录操作意图，
保存和查询 checkpoint，并负责重启后的意图对账。
