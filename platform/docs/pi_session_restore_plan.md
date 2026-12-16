# Pi 运行时状态恢复

[Pi 适配器](../agents/pi/src/lib.rs)实现 `AgentRuntime`。宿主负责提供工作区和 `OperationBackend`，适配器只恢复 Pi 自己的状态。

## 持久化状态

Pi 通过 `RuntimeStateSnapshot` 保存版本化的私有状态。执行程序和扩展从当前部署配置解析。

Pi 的 JSONL 文件保存在各运行时实例的私有目录中。恢复前，[文件校验逻辑](../agents/pi/src/session_file.rs)检查最新文件中的最后一条消息是否为完整的 assistant 终态，跳过回合结束后追加的簿记记录。

SIGKILL 可能把正在写入的 JSONL 截成半行 JSON，或留在该 turn 的 user / toolResult / pending assistant 记录上。恢复路径把这三种“崩溃尾”视为可截断：先回收该 session 遗留的 worker 进程组，再把文件 truncate 到最后一条完整 assistant turn，然后重新校验。没有完整 turn 时删除不完整文件并以空历史继续；目录缺失、I/O 错误等非尾部损坏仍 fail closed。被丢弃的只是未完成的 in-flight turn，不会把它交给新进程续跑。

## 恢复边界

- 运行时不持有 `InstanceManager`，不负责环境回收或删除工作区快照。
- 遇到无法识别的状态版本时拒绝恢复。
- worker 崩溃时报告 `WorkerUnavailable`。已接受的回合只能产生一个终态事件。
