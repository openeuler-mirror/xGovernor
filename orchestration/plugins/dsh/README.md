# dsh plugin

`xg-go setup` registers the OpenCode and xiaoO plugins. If you already use
dsh, register its plugin separately after installing `xg-go`.

```sh
xg-go install --target dsh
```

To remove the plugin, run this command before uninstalling `xg-go`.

```sh
xg-go install --target dsh --uninstall
```

The installer edits its marked block in the dsh home patch. The installed
registration launches `xg-go --config /absolute/path/config.json mcp` using
the configuration selected at installation.

`--config-dir` sets the common root for `cordis.patch.yml`,
`skills/xg-go/SKILL.md` and `.xg-go-install.json`. The default root is
`$DSH_HOME` or `~/.dsh`. The installer expects a YAML block sequence and
checks the marked block and Skill before uninstalling them.

When `xg_go_command` returns `confirmation_required`, show the preview,
including any missing submodules and upload manifest. Once the user agrees,
append `--confirm TOKEN` using `confirm_token` and retry with the same
arguments. Review a new preview if the workspace or credentials change.

Run the installer test from the repository root.

```sh
python3 -m unittest discover -s orchestration/plugins/dsh -p test_install.py
```
