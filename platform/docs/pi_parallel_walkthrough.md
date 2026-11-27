# 并行使用两个 Pi 会话

同一服务可以打开多个 Pi 1.2.0 会话。每个会话有自己的运行时、桥接令牌、工作区和事件流。并发仍受模型服务配额与沙箱容量限制。

先按[单会话指南](pi_walkthrough.md)启动服务、配置名为 `solver` 的模型，并在 Bash 中定义 `pi_api`、`open_pi` 和 `submit_pi`。以下示例使用两个 E2B 沙箱，需有足够的模型和沙箱配额。

## 打开会话并提交任务

```bash
open_pi pi-example-a solver
open_pi pi-example-b solver
```

记下两个不同的 `runtime_id`，替换示例中的值。

```bash
RUNTIME_A=YOUR_FIRST_RUNTIME_ID
RUNTIME_B=YOUR_SECOND_RUNTIME_ID
submit_pi "$RUNTIME_A" "Write A to a file called marker.txt in the workspace."
submit_pi "$RUNTIME_B" "Write B to a file called marker.txt in the workspace."
```

分别使用两份回执的 `turn_id`，替换下面的占位符后并发订阅流。每个会话的文件与工具输出只出现在该会话的流中。

```bash
pi_api "/api/v1/sessions/$RUNTIME_A/turns/YOUR_FIRST_TURN_ID/events" --no-buffer > pi-a.events &
stream_a=$!
pi_api "/api/v1/sessions/$RUNTIME_B/turns/YOUR_SECOND_TURN_ID/events" --no-buffer > pi-b.events &
stream_b=$!
wait "$stream_a"
wait "$stream_b"
```

两条流都到达终态后，可向每个会话再提交一轮读取 `marker.txt`，核对各自工作区中的内容。最后执行：

```bash
pi_api /api/v1/sessions/close --json "{\"runtime_id\":\"$RUNTIME_A\"}"
pi_api /api/v1/sessions/close --json "{\"runtime_id\":\"$RUNTIME_B\"}"
```
