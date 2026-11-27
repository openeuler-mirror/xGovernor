# dsh plugin

See the [installation guide](../../../docs/install.md#安装平台插件) and
[platform usage](../../../docs/usage.md#平台插件与-skill).

The installer edits only its marked block in the dsh home patch and installs
the shared filesystem Skill. Keep the ownership manifest beside the patch.
The installer expects a YAML block sequence and checks the marked block and
Skill before uninstalling them.

For a workspace upload, show the manifest and obtain confirmation. Send the
returned `workspace_approval` as `approval.workspace` with the same start
key. Copy `manifest_ref` unchanged as an opaque string. Request a new preview
after a workspace or upload credential change.

Run the installer test from the repository root.

```sh
python3 -m unittest discover -s orchestration/plugins/dsh -p test_install.py
```
