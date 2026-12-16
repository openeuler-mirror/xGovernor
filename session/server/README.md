# 会话服务

`session-server` 构建 `xg-server`，将 HTTP/SSE 请求交给会话核心。会话层拥有
租约、会话投影和 checkpoint。执行由共享平台提供。

部署、鉴权及环境变量见[安装指南](../../docs/deploy.md#部署-xg-server)和
[配置参考](../../docs/configuration.md#xg-server-环境变量)。
外部协议见 [HTTP/SSE 接口](../docs/http_api.md)。

```sh
cargo test --locked -p session-server
```

Docker provider registration is conditional on deployment configuration.
Recovery deduplicates repeated preflight errors for the same missing image.
See the [Docker deployment settings](../../docs/configuration.md#xg-server-环境变量).

## Hosted xg-go entry

运行入口复用编排的配置、执行能力准入和持久状态。绑定会话入口先校验写者租约
与会话代际，再展示运行预览。`/xg-go` 可通过 `ext.xg_go.config` 指定运行配置。
用户同意后，在原命令末尾加上 `--confirm TOKEN`，用预览返回的 `confirm_token` 替换 `TOKEN`。
服务随后准备当前会话的工作区快照并提交运行。后台准备和回写状态保存在会话数据库。
用 `XG_GO_WORKSPACE_ROOTS` 授权普通 HTTP MCP 访问指定的主机工作区。
客户端提交原始绝对路径，运行管理在该根下打开工作区和 Git 管理目录。
用 `XG_GO_ALLOWED_ORIGIN` 配置允许的浏览器来源。
全局运行入口与绑定入口的请求差异见 [Hosted xg-go](../docs/http_api.md#hosted-xg-go)。
