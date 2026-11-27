# session-contract

Governor daemon 与外部客户端之间的 HTTP/SSE **线协议**（wire contract）。定义会话的 open/submit_turn/answer_interaction/cancel/close/fork 等请求/响应/事件类型。

**边界**：只描述"协议长什么样"，不含任何运行时逻辑——不知道 pi/local/e2b 是什么，也不知道请求最终怎么被处理。运行时特有的输入/事件放进 `ext`(`SessionExtensions = BTreeMap<String, Value>`) 这个不透明字典里，对本 crate 而言永远是 opaque JSON，不解析、不校验内容。

**谁依赖它**：`session/server`(HTTP 层序列化/反序列化)、`session/core`(领域层用它的类型作为输入/输出契约)。它不依赖 `platform-contracts-sandbox`/`platform-contracts-operation`——三层协议互相不知道对方存在。

## Terminal metering

`TurnCompleted.usage` and `TurnFailed.usage` use `SessionUsageReport`. Known
counts serialize as the existing object with `input_tokens`, `output_tokens`
and `total_tokens`; genuine zero consumption remains an object with three zeros.
Unknown metering serializes as the string `"unknown"`. It is never an empty
object or zero counts. A missing usage field decodes as Unknown; numeric objects
must contain all three unsigned counters. Null and partial objects are rejected.

Rust consumers must match Known/Unknown explicitly. Older numeric decoders reject
unknown reports; clients must fail the affected metering-dependent operation
instead of substituting zero or continuing a budget with incomplete totals.
This representation supplies no metering source or budget enforcement.
