# Dokana：普通 Pi 的 Linux 本地安装包

此包适用于 x86-64 Linux（glibc）和 Pi 1.8.x。包内带有 Rust 引擎、TS 扩展、`smol-toml` 和角色提示词，不需要源码目录、Cargo 或额外运行 `npm install`。Pi 本身及模型配置不随包提供。

## 项目级安装与卸载

在要启用 Dokana 的项目根目录中操作。Pi 1.8.x 的本地安装源应指向**解包后的目录**，而不是 `.tgz` 文件。先把包解到一个计划保留的位置：

```sh
archive=/absolute/path/to/pi-dokana-rs-0.1.0.tgz
pkg="$PWD/.pi/packages/pi-dokana-rs-0.1.0"
mkdir -p "$pkg"
tar -xzf "$archive" -C "$pkg" --strip-components=1
pi install -l --approve "$pkg"
pi list --approve
pi
```

`-l` 只写本项目的 `.pi/settings.json`，不改用户全局设置。`--approve` 为该次命令信任项目本地资源，只在信任该项目时使用。未经信任时，直接运行 `pi list` 可能看不到项目包。启动时按 Pi 的提示批准项目资源。安装只登记路径，不复制包目录。若移动包目录，先用旧路径卸载，再用新路径安装。只想临时使用时可运行 `pi -e "$pkg/extensions/plugin.ts"`，不登记配置。

从同一项目卸载：

```sh
pi uninstall -l --approve "$pkg"
```

卸载只移除项目登记，不删除解包文件、任务状态或 Pi 会话记录。不再使用时，可以另外删除解包目录。

## 使用方式

包 manifest 只加载 `extensions/plugin.ts`。普通 Pi 增加 `delegate`、`task_status` 和 `cancel`，不切换模型或系统提示词。任务需要保存会话，请勿使用 `--no-session`。请先在 Pi 中配置模型及其凭据，并在 `~/.pi/agent/pi-dokana.toml` 为要调用的专员添加模型配置，例如：

```toml
[agents.explorer]
model = "provider/model-id"
thinking = "off"
```

将示例模型换成 Pi 中的完整 `provider/model` ID。其他可用专员为 `oracle`、`low-worker`、`medium-worker`、`deep-worker` 和 `frontend-worker`。普通 Pi 不要求 `[agents.alfred]`。不要把凭据写入此 TOML。

专用 Alfred 入口仍可单独启动，需要 `[agents.alfred]`：

```sh
pi --no-extensions --no-builtin-tools --no-mcp --no-approve -e "$pkg/extensions/frontend.ts"
```

不要在同一会话同时加载普通入口和专用 Alfred 入口。`worker-bridge.ts` 只由引擎用于启动专员。

专用 Alfred 入口提供 `delegate`、`task_status`、`session_status`、统一的 `send`、`cancel` 及工作区工具。委派可用 `delegate({role,prompt})` 新建会话，或用 `delegate({session_id,prompt})` 恢复稳定专员会话；成功回执包含 `task_id`、`request_id`、`session_id`。`send({task_id,message,mode})` 的 `mode` 为 `"steer"` 或 `"follow_up"`。专员也可用 `send` 向直属父任务报告进度；其原有只读/写入工具不变，但不会获得委派、等待、状态查询或取消能力。进度消息只追加上下文或进入指定繁忙队列，不会在空闲时启动新回合。详细语义见[扩展说明](../extensions/README.md)。

默认使用包内 `bin/dokana-engine`、`extensions/worker-bridge.ts` 和 `prompts/`，引擎从 `PATH` 调用 `pi`。仍可显式设置 `DOKANA_ENGINE`、`DOKANA_WORKER_EXTENSION` 和 `DOKANA_PI`（建议用绝对路径）。已有作用域守护进程继续使用启动时的环境；验证新的路径或环境设置时请使用新的 Pi 会话 ID。
