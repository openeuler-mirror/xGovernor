# 已安装 OpenCode 入口端到端测试

本测试默认不启用，运行前需要：安装到私有 `XG_GO_E2E_HOME` 的生产安装包、已配置好的 E2B 后端、支持 ACP 的 OpenCode 以及模型凭据。缺少显式输入时，测试会自动跳过并说明原因。

请准备一个使用新 `start_key` 和 `local_repository` 来源的离线通用请求，审阅 E2B 上传预览，并将已批准的 `workspace.manifest` 保存为请求文件顶层的 `expected_manifest`。将 `XG_GO_E2E_OPENCODE_REQUEST` 设为该请求文件路径，将 `XG_GO_E2E_OPENCODE` 设为 OpenCode 可执行文件的绝对路径，并将 `XG_GO_E2E_TIMEOUT` 设为允许的监控时长（单位秒，默认 `3000`）。

```sh
python3 -m unittest discover -s tests/e2e -v
```

测试会安装插件并启动 OpenCode。探针调用 `xg_go_command`，核对上传清单与 `expected_manifest` 完全一致后，才使用 `confirm_token` 追加 `--confirm TOKEN` 并以相同的 `start_key` 重发命令，随后使用配置的求解者模型运行并取回结果。

宿主机需要具备创建和停止 systemd 单元的权限。执行时请持有服务器的重型任务锁，并对 worker 和监控单元一并限额。在收集完资源标识与验证证据前，请保留私有主目录和运行记录。
