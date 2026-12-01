# 会话服务

`xgovernor-server` 提供单个 HTTP/SSE 监听面。设置 `XGOVERNOR_BEARER_TOKEN` 为不含空白的非空服务令牌；未设置或非法时拒绝启动。客户端对全部已挂载路由（包括 health）发送 `Authorization: Bearer <token>`。所有通过认证的客户端共享一个服务身份，并可操作现有会话与 checkpoint；请仅向受信调用方分发令牌。

`XGOVERNOR_BIND_ADDR` 默认为 `127.0.0.1:8787`。对外部署应在 TLS 反向代理后提供服务。`XGOVERNOR_DATA_DIR` 默认为 `~/.xgovernor`，保存会话库、provider 账本与运行时目录。令牌变更需重启服务。

[HTTP/SSE 接口](../docs/http_api.md) 描述会话、租约、checkpoint、文件操作与事件流。

## 配置迁移

| 旧配置或环境变量 | 当前配置或行为 |
| --- | --- |
| `[admin].tokens`、`[[tenant]].tokens`、`XGOVERNOR_TENANT_TOKENS_JSON` | 单个必填 `XGOVERNOR_BEARER_TOKEN` |
| `tenants.toml`、`XGOVERNOR_TENANTS_CONFIG_PATH` | 不再读取 |
| `SIGHUP` 策略热重载 | 不再安装热重载处理器；通过重启更换令牌 |
| `XGOVERNOR_TENANT_BIND_ADDR` | 不再读取；仅 `XGOVERNOR_BIND_ADDR` 监听 |
| admin 监听必须绑定 loopback | 由 `XGOVERNOR_BIND_ADDR` 配置唯一监听地址 |
| 租户 `max_sessions`、`max_requests_per_minute` | 删除会话数准入和每分钟请求限流 |
| 租户 `max_sandboxes`、`XGOVERNOR_{LOCAL,E2B}_MAX_SANDBOXES_PER_OWNER` | 不再读取；仅按 backend 全局上限准入 |
| 未配置令牌时的隐式 admin 模式 | 删除；启动必须配置服务令牌 |

租户管理路由已删除，返回 404。请求体或 header 中声明的租户身份不能改变服务端认证身份。请求体大小、非 SSE 并发、超时、事件流容量与租约限制继续生效。

## 实例配额

local 与 E2B 分别读取 `XGOVERNOR_LOCAL_MAX_SANDBOXES_GLOBAL`、`XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL`，默认 1024。Docker 使用 `XGOVERNOR_DOCKER_MAX_CONTAINERS`（默认 2）。上限对该进程内同一 backend manager 的全部实例生效，服务身份与内部运行身份均无豁免；关闭并确认资源释放后恢复额度。owner 仅记录资源归属，不产生单独的上限。

各进程/独立 manager 的计数互不共享；当前上限不是跨进程或外部平台账号配额。命令行运行的 manager 同样执行其配置的全局上限。
