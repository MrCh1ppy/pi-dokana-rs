# Dokana Engine

Dokana Engine 是一个用 Rust 编写的本地守护进程。它将委派给 Pi 的工作记入日志，并为每个任务实际启动一个 Pi RPC 工作进程。状态按规范化后的工作目录与 Pi 会话 ID 的组合隔离，不在不同机器间协调。

## 构建与测试

需要 Rust/Cargo，以及可通过 `PATH` 找到的 Pi 1.8.x 可执行文件（也可通过 `DOKANA_PI` 指定）。

```sh
cargo build --release
cargo test
```

Rust 测试涵盖幂等委派、工作进程等待与恢复之间的竞态、单事件认领、按代次和角色授权、取消时隔离旧代次、仍有未结子任务时提前完成，以及重启恢复。Pi 端到端测试单独运行，参见 `tests/e2e/README.md`。

## 接入 Pi 扩展

先在 Pi 中配置好模型，再从仓库根目录运行：

```sh
cargo build --offline --locked  # 要求依赖已缓存
# 若要为新启动的守护进程覆盖工作进程所用的模型：export DOKANA_MODEL=provider/model
DOKANA_ENGINE="$PWD/target/debug/dokana-engine" pi --no-extensions -e "$PWD/extensions/frontend.ts"
```

这会使用 Pi 中配置的模型启动前台交互会话。如果要在不使用凭据的情况下进行本地回环测试，请改用 `tests/e2e/run.py all`。扩展会按需运行 `dokana-engine serve --cwd PATH --session SESSION_ID`。这条命令会启动或找到对应作用域内独立运行的守护进程，输出一行 JSON 后退出：

```json
{"socket":"/run/user/1000/dokana-….sock","token":"…"}
```

守护进程将 SQLite WAL 日志和私有令牌保存在 `$XDG_STATE_HOME/dokana/<scope>/`（或 `~/.local/state/dokana/<scope>/`）下。套接字权限为 `0600`；守护进程令牌用于前端连接。请求采用 JSON-RPC 2.0 格式，以换行符分隔。每条连接必须先发送 `hello`。每个工作进程都会收到根据自身工作进程 ID 和代次通过 HMAC 派生的专用权限凭据，不能用它以前端或其他工作进程的身份通过认证。

前端使用 `delegate`（参数为 `request_id`、`prompt` 和可选的 `anchor`）、`task_status`、`cancel`、`poll` 和 `ack`。前台可通过已认证的 `viewer_scope {anchors:[...]}` 设置只读 Viewer 范围并签发短期 scope token；不得由 Viewer 客户端声明或修改 anchors。更新范围时撤销旧 token；只追加 anchors 时保留匹配历史，移除旧 anchor 或清空范围时清除旧活动。Viewer 不得通过命令行参数或环境变量传递凭据；只经 owner-only 私有文件交付，watch 校验并消费该文件，且只连接已运行 daemon。

不传 `task_id` 时，`task_status` 返回 `{running_count,pending_events,tasks:[{task_id,status,...}]}`，只列出锚点位于当前 Pi 分支上的顶层任务。这些锚点由前端扩展根据 Pi 历史记录生成并提供，而不是取自模型调用工具时传入的参数。传入 `task_id` 时，只有任务在当前分支上可见，才会返回同样的精简任务条目。工作进程通过 `hello` 完成认证时，其工作进程 ID 会与该连接绑定；不传 `task_id` 的状态查询只列出该工作进程的直接子任务，指定 `task_id` 的查询也仅限直接子任务。两种状态查询都不包含任务结果、锚点或代次；结果仍通过 `poll`/`wait` 交付。工作进程使用 `delegate`、`task_status`、`cancel`、`wait`、`ack`，以及扩展的 `settled` 生命周期通知。工作进程调用 `wait` 时，可以传入其委派任务的 `request_id`（推荐，因为它是稳定的重放键），也可以传入 `task_id`，或者两者都不传，以获取或等待最早尚未确认的子任务。当结果尚未就绪时，`wait` 会立即返回 `{waiting:true,terminate:true}`，让 Pi 结束本轮运行，而不阻塞守护进程的 RPC 连接。使用相同的 `request_id` 重试 `wait` 会返回同一个已持久化的终态事件，即使先前的同步响应丢失也是如此。

工作进程的权限凭据相关环境变量为 `DOKANA_SOCKET`、`DOKANA_TOKEN`、`DOKANA_WORKER_ID` 和 `DOKANA_GENERATION`。Pi 运行时会禁用扩展自动加载和内置工具；显式加载的工作进程桥接扩展只注册允许使用的工作区工具和 Dokana 工具。桥接扩展默认使用仓库中的 `extensions/worker-bridge.ts`；部署到其他位置时，请设置 `DOKANA_WORKER_EXTENSION`。

守护进程将其启动环境中的 `DOKANA_MODEL` 作为 `--model` 参数传给每个工作进程。未设置时，传入 `kimi-coding/kimi-for-coding`。工作进程既不使用 Pi 中配置的默认模型，也不继承前台会话的模型，而且不能按角色分别设置模型。请使用 `provider/model` 格式的标识符，不要填入凭据。重新连接到已有守护进程不会改变其环境变量。如果想查看实际选用的模型，又不向模型提供商发送请求，可以用相同的 `--model` 以 RPC 模式启动 Pi，并且只发送 `get_state`。

在 `agent_settled` 时，监督器以 Pi 1.8 的 `message_end.message` 为准判定结果：只有 `stopReason: "stop"` 且 `content` 中有非空文本块才算成功。监督器会拼接文本块，排除思考块和工具调用块。模型提供商报错、运行中止、输出为空，或停止原因不表示最终完成，都会使任务进入 `needs_review`。诊断信息包括任务 ID、代次、工作进程 PID 和退出信息、提供商与模型、停止原因、内容块类型，以及经过清理的错误和 stderr 信息。API 密钥、令牌和授权信息的值会被遮蔽；提示词、思考内容和原始非文本消息块不会被复制到任务诊断信息中。尚未取得结果的 `wait` 在本轮运行结束时只会让任务进入等待状态，不会被当作任务的最终结果。

## 状态与故障处理语义

- Viewer 活动仅存于 Engine 进程内固定容量 512 的广播/回放环；绝不写入 SQLite。重启后 cursor 从零重新开始，只能得到新进程的快照/事件。订阅者慢于回放容量时会得到 `gap` 和 `reset`，客户端应丢弃旧视图并采用新快照。首次设置范围和只追加 anchors 时保留匹配事件；移除旧 anchor 或清空范围时清除旧事件。每次更新都撤销前一 token；token 当前有效期为 10 分钟。
- Viewer 的权限是独立读权限：只接受当前前台通过 `viewer_scope` 签发、未过期且未撤销的 token；只允许 `observe`、`viewer_snapshot`/`viewer_wait`，不会因客户端提供 anchors 而扩大可见范围。任务生命周期状态变化由 Engine 产生；Pi 工具事件只包含白名单工具类别、调用 ID、结果状态和耗时，不包含 arguments 或结果。子任务归属沿 worker owner 链追溯到顶层 anchor。原始 Pi RPC、thinking、工具输出与结果不进入 Viewer 活动流。

- 每个守护进程通过一个执行阻塞操作的 actor 线程访问 SQLite。没有固定的工作进程池；每接收一个任务，都会为其启动独立的 Pi 进程。
- 每个任务只由一个代次认领。终态及其对应事件在同一个事务中提交；使用相同的 `request_id` 重试不会创建新任务。
- `cancel` 会使当前代次失效，提交一个 `needs_review` 事件，并终止仍在运行的工作进程。取消不保证撤销工具已经造成的外部副作用。
- 在 Linux 上，Pi 子进程使用 `PR_SET_PDEATHSIG`（`SIGKILL`），并在执行前的钩子中检查父进程 PID，以消除父进程退出时的竞态。这一机制只保障直接启动的 Pi 工作进程能够被清理，并不是可以管理任意后代进程的通用进程树或 cgroup 监督器。
- 守护进程启动时，会在套接字接受客户端连接之前，将所有已持久化、状态为 `queued`、`running` 或 `waiting` 的任务标记为 `needs_review`，并为每项任务写入持久化事件。不会自动重放执行情况不明的提示词。如果子任务在父任务结束后才完成，父任务的 `completed_with_unawaited` 结果或状态会反映这一情况；父任务不会被悄悄重启。
- 在收到 `ack` 之前，事件按至少一次的语义投递；稳定的任务请求 ID 允许工作进程重试 `wait` 以取得响应。如果工作进程在收到结果后、确认前崩溃，就可能再次收到同一结果。工具副作用本身不保证恰好发生一次。
- 如果工作进程已在事务中认领事件，但守护进程在 `wait` 响应到达 Pi 之前退出，重启时不会释放该认领，以免发生不安全的自动重放。受影响的活动任务会进入 `needs_review`；其结果包括中断时的状态和代次、`wait` 请求（若有记录），以及每个相关未确认事件的 `event_id`、任务 ID、状态、结果、`claimed_by` 和确认状态。前端仍可通过 `poll` 获取持久化事件，以核对状态。可运行 `python3 tests/e2e/claim_window.py` 精确验证这一时间窗口（仅用于测试）：脚本会在通信链路中插入 Unix 域套接字（UDS）中继，确认 SQLite 中已记录认领且 `acked=0`，然后在转发 `wait` 响应之前向真实守护进程发送 `SIGKILL`。
- 引擎目前依赖 Unix 域套接字，并依靠 Linux 的进程退出信号机制保证直接子进程得到清理；已安装的 Pi 还必须使用与经过测试的 Pi 1.8.x 格式一致的 RPC 协议。它面向受信任的本地用户账户，不适合作为对网络开放的多租户服务。

## Alfred 只读活动面板（实验性）

Rust Engine 支持 `dokana-engine watch --cwd PATH --session ID --viewer-credential-file PATH`，只连接已有 daemon，不会启动 Worker 或守护进程。凭据经当前用户 `0700` 临时目录中的 `0600` 文件交付；watch 校验 owner/mode，读取后立即删除。前台通过认证 RPC `viewer_scope {"anchors":[...]}` 设置分支范围并签发短期只读 token；Viewer 不能自报 anchors。Viewer 写 RPC 和过期 token 均被拒绝。

token 通过 pane 的本地私有 socket 交付 pane bootstrap，再写入私有凭据文件；不会进入 `watch` 的 argv 或环境变量。scope 更新时 UI 清屏并按新 grant 重启 watch 子进程，只回放当前范围保留的活动。自动开窗和 `/alfred` 都要求 Zellij 支持 `new-pane --no-focus --tab-id --close-on-exit` 及 `list-panes --json`；缺少这些能力时，只能在独立终端或手动创建的 pane 里，持有效私有凭据文件运行 `watch`。

- 终端 Viewer 先读快照，再等待 `viewer_wait` 通知后读取增量。等待事件的 `wait_target` 和快照的 `waiting_on_task_id` 指向实际可见的直接子任务；界面使用与子任务活动行相同的短 ID。快照仍保留请求键 `waiting_on`，任务结果仍只走原有 `wait`/`poll`。
- `delegated` 事件携带完整 prompt 原文（也可能含敏感文本）。交互面板默认显示摘要，按 `Enter` 展开或收起当前可见委派，按 `e` 切换当前任务的全部委派，左右键切换顶层任务。展开时保留换行并将终端控制字符显示为字面转义；非 TTY 输出仍只有摘要。
- 普通工具事件按 `toolCallId` 配对，仅显示白名单工具类别、调用 ID 摘要、状态与耗时；`delegate` 不重复记为普通工具事件。工具参数、错误文本、输出与结果、原始 Pi RPC 和 thinking 不在 UI 呈现。
- scope token 当前仅存在 daemon 内存中，不能由其他本地客户端重建；daemon 重启会令旧 token 全部失效。
- 简化 loopback RPC 示例（先以 `frontend` hello，anchors 必须来自 Pi 当前 branch；再把返回 token 交给 viewer）：

```json
{"jsonrpc":"2.0","id":1,"method":"hello","params":{"role":"frontend","token":"<frontend-token>"}}
{"jsonrpc":"2.0","id":2,"method":"viewer_scope","params":{"anchors":["<branch-entry-id>"]}}
{"jsonrpc":"2.0","id":1,"method":"hello","params":{"role":"viewer","token":"<scope-token>"}}
{"jsonrpc":"2.0","id":2,"method":"observe","params":{"cursor":0}}
{"jsonrpc":"2.0","id":3,"method":"viewer_wait","params":{"token":"<scope-token>","cursor":0}}
```

Viewer 发送额外的 `anchors` 参数会被忽略；范围只读取 daemon 内存中最后一次由认证前台写入的 scope。`viewer_scope {"anchors":[]}` 清除旧 scope 并撤销之前的 token。
