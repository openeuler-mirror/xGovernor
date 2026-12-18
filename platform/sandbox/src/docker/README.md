# Docker 提供方

Docker 支持目前处于暂停状态。对于本机仓库，请使用 [worktree](../worktree/README.md) 或 [E2B](../../../../docs/configuration.md#在-e2b-上运行)。

## 支持的功能

每个分支运行在独立容器中。待运行的代码来自镜像内的 Git 仓库；如需上传本机工作区，请使用 E2B。启用快照后，各分支可将同一文件系统镜像恢复到各自独立的可写层。

## 要求与限制

需使用启用了 cgroup v2 以及 CPU、内存、swap 和 PID 限制的本机 Linux Docker 守护进程。Docker 与宿主机共享内核；本提供方使用非特权工具用户且不发布任何端口。请仅使用受信任的本机镜像。

带有 `bootstrap: true` 的模板会使用安装前缀下 `share/xgovernor/docker-bootstrap` 中内置的 `bootstrap.py`、`helper.py` 和 `command_tree.py`，由提供方以只读挂载方式绑定进容器。镜像需提供 Python 3.11 或更高版本。引导执行在 seccomp 与 `no-new-privileges` 约束下仅保留 `CHOWN` 能力，用于在暴露工具前准备目录属主；工具执行显式使用 UID/GID `10001`。恢复后的容器使用该默认用户及空的能力边界集。

在本目录的 `image/` 构建上下文中构建内置工具镜像：

```sh
docker build -t xgovernor-tool-prototype:v2 platform/sandbox/src/docker/image
```

如果部署将引导文件存放在其他归属部署的绝对路径，请设置 `XGOVERNOR_DOCKER_BOOTSTRAP_DIR`。工具文件传输和命令输出默认不设大小上限；可设置 `XGOVERNOR_DOCKER_TOOL_FILE_BYTES` 或 `XGOVERNOR_DOCKER_OUTPUT_BYTES` 施加显式限制。搜索默认不设条目上限；设置 `XGOVERNOR_DOCKER_SEARCH_ENTRIES` 后，若匹配数超过上限，会以截断搜索形式报告上限和实际匹配数，可缩小查询范围或调高上限以获取更多结果。产物导出按调用方的导出上限分块读取。部署前请使用内置的协议 4 辅助脚本重建旧版工具镜像或更新部署引导文件。`xg-go` 后端默认启用文件系统快照。网络策略在后端配置中设定，对使用该后端的运行保持固定：离线运行使用 `network_mode: "none"`；启用网络的后端须在宿主机 Docker 网桥上禁用容器间通信。

创建快照时会先停止源容器以使文件系统写入进入静默状态，提交其可写层，并在检查点完成后重启源容器。恢复或重建的容器以全新进程启动，每个恢复出的容器拥有基于不可变快照的独立可写层。在相关引用释放前，请保留本机的源镜像与快照镜像。

## 资源过期与回收

对于 `xg-go` 运行，部署标签为 `xg-go-<run_id>`，状态目录为运行目录下的 `docker-state`。可通过匹配的标签和状态目录在 Docker 中定位对应资源。容器与快照的存活时间在创建时由 `XGOVERNOR_DOCKER_RESOURCE_TTL_SECS` 和 `XGOVERNOR_DOCKER_SNAPSHOT_TTL_SECS` 固定，默认均为 24 小时；请确保容器存活时间覆盖预期的分支执行时长。

请独立于 xGovernor 配置定期任务以执行过期清理，使用与提供方相同的部署 ID、状态目录、本机 Docker socket 与 CLI，并为受影响的运行设置 `RUN_DIRECTORY` 和 `RUN_ID`：

```sh
python3 platform/sandbox/src/docker/reap_expired.py \
  --state-dir "$RUN_DIRECTORY/docker-state" --deployment "xg-go-$RUN_ID"
```

清理脚本会对照部署记录核查 Docker 标签，跳过存在已知依赖的镜像。缺少有效归属或过期信息的资源可能会继续留在磁盘上。

## 已知问题

- worker 崩溃可能遗留容器或快照镜像；恢复过程被中断也可能留下未释放的快照引用或预占。单次列表中缺少某容器并不能完整反映原始请求状态——再次尝试恢复前，请保留运行记录并检查 Docker 状态。
- 自动过期清理可能会漏掉尚未记录或正在创建中的容器与快照。请检查 worker 日志并确认配置的镜像存在。
- 较慢的 Docker Engine 可能会将恢复创建与快照操作串行化。即使维护轮次正常返回，也请检查 worker 日志中是否存在清理错误。

排查失败的运行时，先停止受影响的 worker，将 `DEPLOYMENT` 设为对应的部署标签，并使用与 xGovernor 相同的 Docker socket。例如在默认本机 socket 上执行：

```sh
docker container ls -a --no-trunc \
  --filter "label=io.xgovernor.docker-prototype=$DEPLOYMENT"
docker image ls -a --no-trunc \
  --filter "label=io.xgovernor.docker-prototype=$DEPLOYMENT"
```

用 `docker container inspect` 和 `docker image inspect` 查看完整 ID 与标签，并与受影响的运行记录比对。确认已停止的容器可用 `docker container rm ID` 删除；确认没有任何容器或保留快照引用该镜像后，再用 `docker image rm ID` 删除。归属不确定的资源及关联配额记录请予以保留，交由管理员复核。
