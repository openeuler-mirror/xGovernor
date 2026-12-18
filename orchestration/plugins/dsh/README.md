# dsh 插件

`xg-go setup` 默认注册 OpenCode 和 xiaoO 插件。如果你正在使用 dsh，请在安装 `xg-go` 后单独注册其插件：

```sh
xg-go install --target dsh
```

卸载 `xg-go` 前，先运行以下命令移除该插件：

```sh
xg-go install --target dsh --uninstall
```

安装器会编辑 dsh 主目录补丁文件中的标记区块。已安装的注册项会使用安装时选定的配置启动 `xg-go --config /absolute/path/config.json mcp`。

`--config-dir` 指定 `cordis.patch.yml`、`skills/xg-go/SKILL.md` 和 `.xg-go-install.json` 的共同根目录，默认为 `$DSH_HOME` 或 `~/.dsh`。安装器要求文件为 YAML 块序列格式，并在卸载前校验标记区块和 Skill。

当 `xg_go_command` 返回 `confirmation_required` 时，向用户展示预览（含缺失子模块和上传清单）。用户同意后，用 `confirm_token` 替换 `TOKEN` 追加 `--confirm TOKEN`，并保持其余参数不变重试。若工作区或凭据发生变化，需重新审阅新预览。

在仓库根目录运行安装器测试：

```sh
python3 -m unittest discover -s orchestration/plugins/dsh -p test_install.py
```
