# 离线执行回放

在仓库根目录运行回放门禁测试：

```bash
cargo test --locked -p orchestration-run-manager --test execution_replay
```

测试会启动真实的算法进程，并通过注入的回放后端运行正常的持久化 worker。后端将每个业务请求与录制的对应请求逐项比对，并返回录制的响应。首次不匹配时会报告调用位置、执行方法和指向差异字段的 JSON Pointer；存在未消费的尾部录制条目同样会导致测试失败。门禁在回放前会先校验夹具内容，全程不需要凭据、模型访问或云端 SDK。

示例算法等待一次 Agent 回合的纯文本回复，然后在一个小型上传的 Git 工作区中写入并回读一个文件。worker 通过常规入口验证最终选择、补丁交付、归档导出和清理。测试还会复制一份临时算法并修改其 Agent 输入，以验证不匹配检测器。重复的能力读取必须与录制头部一致。运行级本地 ID、交付截止时间、租约时间戳和 worker 生成的计数器会被归一化；轮询与重复续期允许随调度波动，但对未签发作业的请求、终态结果以及租约设置仍须严格匹配。

如需重新生成 `normal` 夹具，启用录制功能并使用 `scenario.json` 及 `algorithms/` 下的算法：初始化一个包含已暂存 `answer.txt`（内容为字节 `0\n`）的 Git 仓库，将请求指向该工作区，并将 `limits.host_operation_timeout_ms` 设为 `120000`、`export_max_bytes` 设为 `268435456`。录制运行完成后，将封存的录制文件及其工作区归档交给清理脚本：

```bash
python3 orchestration/tests/replay/clean.py \
    --recording "$run_dir/execution-recording.raw.jsonl" \
    --archive "$run_dir/workspace.tar" \
    --output normal.json
python3 orchestration/tests/replay/clean.py --check normal.json
```

请妥善保管原始录制文件和导出归档，切勿公开。清理脚本会替换运行与资源标识符及本机路径，仅保留预期的简短回复，并在重建可复现归档前校验合成工作区载荷。

对于其他夹具，将启动请求的 `content` 设为下表中的场景值；清理时通过 `--scenario` 传入相同值，仅对导出归档的场景提供归档文件：

| 场景 | 录制输入 |
| --- | --- |
| `no_candidate` | 允许算法在不选择任何分支的情况下结束。 |
| `cancelled` | 在算法报告 `Waiting for cancellation` 后取消正在进行的请求。 |
