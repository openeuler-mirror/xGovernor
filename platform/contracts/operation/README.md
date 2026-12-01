# platform-contracts-operation

一个 provider 实例被 `InstanceManager` attach 之后，注入 agent runtime 的**操作面契约**：`OperationBackend` trait，涵盖 exec、文件读写、搜索、导出、路径类型、权限授予/拒绝、diff 等具体能力。

**边界**：这是 `platform-contracts-sandbox` 特意留白的部分——那边只给一个能力标志位，"实例活着之后到底怎么操作"由这个 crate 说清楚。它不管实例是怎么创建/销毁的(那是 `platform-contracts-sandbox` 的事)，也不管协议怎么在网络上传输(那是 `session-contract` 的事)。

**谁依赖它**：`platform/sandbox`(local/e2b 的具体 backend 实现这个 trait)、`platform/agents/*`(运行时适配器通过它驱动 exec/文件操作，不关心背后是本地进程还是远程沙箱)。

An interrupted command carries the captured streams and the execution state.
Its exit code and deadline status are optional because a transport interruption
can occur before the provider supplies a receipt. A search that exceeded an
explicit provider limit returns `SearchTruncated` with a diagnostic so callers
can distinguish it from a complete search or another operation failure.
