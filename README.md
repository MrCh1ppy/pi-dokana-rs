# Dokana Engine

Dokana Engine 是一个用 Rust 编写的本地守护进程。它记录 Pi 的任务委派，并按任务的角色启动独立的 Pi RPC 进程。状态按规范化后的工作目录与 Pi 会话 ID 的组合隔离，不在不同机器间协调。

## 构建与测试

需要 Rust/Cargo，以及可通过 `PATH` 找到的 Pi 1.8.x 可执行文件（也可通过 `DOKANA_PI` 指定）。

```sh
cargo build --release
cargo test
```

Rust 测试涵盖幂等委派、工作进程等待与恢复之间的竞态、单事件认领、按代次和角色授权、取消时隔离旧代次、仍有未结子任务时提前完成，以及重启恢复。Pi 端到端测试位于 `tests/e2e/`。

## 八个角色与三层路由

委派方向固定为 **Jester → Alfred → 六个专员**。Jester 负责用户对话和需求澄清，并把已获授权的工作交给 Alfred；Alfred 拆分任务、选择专员并汇总结果。Jester 不能跳过 Alfred 直接委派给专员，专员是叶节点，不能再次委派。

| 层级 | 角色 ID | 职责 | 可用工具 |
| --- | --- | --- | --- |
| 1 · 前台 | `jester` | 用户对话、需求澄清、跟踪和汇报任务 | `delegate`（仅 `alfred`）、`task_status`、`cancel` |
| 2 · 协调 | `alfred` | 工程协调、技术决策、整合专员结果 | `delegate`（仅下列六个专员）、`wait` |
| 3 · 专员 | `explorer` | 查找已有证据、文件和符号 | `read`、`grep`、`find`、`ls` |
| 3 · 专员 | `oracle` | 分析复杂问题、根因、架构与取舍 | `read`、`grep`、`find`、`ls` |
| 3 · 专员 | `low-worker` | 简单、低风险的局部实现或检查 | 四个只读工具，加 `bash`、`edit`、`write` |
| 3 · 专员 | `medium-worker` | 需要较多局部推理的实现或诊断 | 四个只读工具，加 `bash`、`edit`、`write` |
| 3 · 专员 | `deep-worker` | 复杂实现和诊断，如跨模块、并发或持久化问题 | 四个只读工具，加 `bash`、`edit`、`write` |
| 3 · 专员 | `frontend-worker` | 视觉、交互、响应式设计及前端实现 | 四个只读工具，加 `bash`、`edit`、`write` |

表中列的是模型可调用的工具，不是底层 RPC 方法。扩展按角色注册或启用工具，拒绝越权调用；引擎也会按已认证的身份和任务角色校验委派目标。按下文方式启动时，Pi 使用 `--no-approve`，不逐次弹出工具审批；委派给 `deep-worker` 也无需单独审批。这不扩大用户授权：只读任务不得修改状态，允许使用 `bash` 也不意味着可以超出任务范围。这些限制不是操作系统沙箱。

每个角色的系统提示词存放在 [`prompts/`](prompts/) 的 `<角色 ID>.md` 中。扩展在会话启动时从自身目录的上一级读取对应文件；部署时请保留 `extensions/` 与 `prompts/` 的相对位置。提示词缺失或为空时，角色会话启动失败。

## 配置模型与思考档位

在 Pi 中配置好模型与提供商凭据，然后在 `~/.pi/agent/pi-dokana.toml` 中为每个要使用的角色添加 `[agents.<角色 ID>]` 表。每个表必须有两个字符串：`model` 是 Pi 中的完整 `provider/model` ID，`thinking` 必须是 `off`、`minimal`、`low`、`medium`、`high`、`xhigh` 或 `max` 之一，且所选模型必须支持该档位。下例只列出三个角色，将示例 ID 和档位换成实际值，其余角色按上表 ID 添加。不要把凭据写进此文件。

```toml
[agents.jester]
model = "provider/conversation-model"
thinking = "low"

[agents.alfred]
model = "provider/coordinator-model"
thinking = "high"

[agents.explorer]
model = "provider/search-model"
thinking = "off"
```

Jester 在前台会话启动时通过 `dokana-engine model-config jester` 读取配置，按完整 ID 查找模型，检查档位支持情况并核对 Pi 实际应用的档位；配置、认证或档位有误时，前台报错并关闭会话。守护进程每次启动 Alfred 或专员任务时重新读取该角色的配置，以 `--model` 和 `--thinking` 启动 Pi，并在发送任务提示词前用 RPC `get_state` 核对实际模型和档位。配置缺失、无效或实际值不匹配时，任务进入 `needs_review`，不使用默认模型、不继承前台模型，也不静默降档。

## 接入 Pi 扩展

完成上述配置后，从仓库根目录运行：

```sh
cargo build --offline --locked  # 要求依赖已缓存
DOKANA_ENGINE="$PWD/target/debug/dokana-engine" \
  pi --no-extensions --no-builtin-tools --no-mcp --no-approve -e "$PWD/extensions/frontend.ts"
```

这会启动 Jester 的前台交互会话。委派需要保存 Pi 会话，请勿使用 `--no-session`。扩展会按需运行 `dokana-engine serve --cwd PATH --session SESSION_ID`。这条命令会启动或找到对应作用域内独立运行的守护进程，输出一行 JSON 后退出：

```json
{"socket":"/run/user/1000/dokana-….sock","token":"…"}
```

守护进程将 SQLite WAL 日志和私有令牌保存在 `$XDG_STATE_HOME/dokana/<scope>/`（或 `~/.local/state/dokana/<scope>/`）下。套接字权限为 `0600`；守护进程令牌用于前端连接。请求采用 JSON-RPC 2.0 格式，以换行符分隔。每条连接必须先发送 `hello`。每个工作进程都会收到根据自身工作进程 ID 和代次通过 HMAC 派生的专用权限凭据，不能用它以前端或其他工作进程的身份通过认证。

前端通过 RPC 调用 `delegate`（参数为 `request_id`、`role`、`prompt` 和可选的 `anchor`）、`task_status`、`cancel`、`poll` 和 `ack`。`anchor` 由前端扩展根据 Pi 历史记录生成，不由模型提供。不传 `task_id` 时，前台的 `task_status` 返回 `{running_count,pending_events,tasks:[{task_id,status,...}]}`，只列出锚点位于当前 Pi 分支上的顶层任务；传入 `task_id` 时也只能查询当前分支可见的任务。工作进程凭据与连接绑定，工作进程的 RPC 状态查询仅限其直接子任务，不代表模型有状态查询工具。状态查询不包含结果、锚点或代次；结果通过 `poll` 或 `wait` 交付。

Alfred 应单独调用 `wait`，不能与其他工具组成同一批调用。它可以传入所委派任务的 `request_id`（推荐，这是稳定的重放键）或 `task_id`，也可以两者都不传，以获取或等待最早尚未确认的子任务。结果未就绪时，`wait` 立即返回 `{waiting:true,terminate:true}`，让 Pi 结束本轮运行，不阻塞守护进程的 RPC 连接。使用相同的 `request_id` 重试 `wait` 会返回同一个已持久化的终态事件，即使先前的同步响应丢失也是如此。

守护进程通过 `DOKANA_ROLE` 标明工作进程的角色，并通过 `DOKANA_SOCKET`、`DOKANA_TOKEN`、`DOKANA_WORKER_ID` 和 `DOKANA_GENERATION` 提供连接信息与权限凭据。工作进程禁用扩展自动加载和内置工具，显式加载 `extensions/worker-bridge.ts`；部署到其他位置时，请设置 `DOKANA_WORKER_EXTENSION`。

在 `agent_settled` 时，监督器以 Pi 1.8 的 `message_end.message` 为准判定结果：只有 `stopReason: "stop"` 且 `content` 中有非空文本块才算成功。监督器会拼接文本块，排除思考块和工具调用块。模型提供商报错、运行中止、输出为空，或停止原因不表示最终完成，都会使任务进入 `needs_review`。诊断信息包括任务 ID、代次、工作进程 PID 和退出信息、提供商与模型、停止原因、内容块类型，以及经过清理的错误和 stderr 信息。API 密钥、令牌和授权信息的值会被遮蔽；提示词、思考内容和原始非文本消息块不会被复制到任务诊断信息中。尚未取得结果的 `wait` 在本轮运行结束时只会让任务进入等待状态，不会被当作任务的最终结果。

## 状态与故障处理语义

- 每个守护进程通过一个执行阻塞操作的 actor 线程访问 SQLite。没有固定的工作进程池；每接收一个任务，都会为其启动独立的 Pi 进程。
- 每个任务只由一个代次认领。终态及其对应事件在同一个事务中提交；使用相同的 `request_id` 重试不会创建新任务。
- `cancel` 会使当前代次失效，提交一个 `needs_review` 事件，并终止仍在运行的工作进程。取消不保证撤销工具已经造成的外部副作用。
- 在 Linux 上，Pi 子进程使用 `PR_SET_PDEATHSIG`（`SIGKILL`），并在执行前的钩子中检查父进程 PID，以消除父进程退出时的竞态。这一机制只保障直接启动的 Pi 工作进程能够被清理，并不是可以管理任意后代进程的通用进程树或 cgroup 监督器。
- 守护进程启动时，会在套接字接受客户端连接之前，将所有已持久化、状态为 `queued`、`running` 或 `waiting` 的任务标记为 `needs_review`，并为每项任务写入持久化事件。不会自动重放执行情况不明的提示词。如果子任务在父任务结束后才完成，父任务的 `completed_with_unawaited` 结果或状态会反映这一情况；父任务不会被悄悄重启。
- 在收到 `ack` 之前，事件按至少一次的语义投递；稳定的任务请求 ID 允许工作进程重试 `wait` 以取得响应。如果工作进程在收到结果后、确认前崩溃，就可能再次收到同一结果。工具副作用本身不保证恰好发生一次。
- 如果工作进程已在事务中认领事件，但守护进程在 `wait` 响应到达 Pi 之前退出，重启时不会释放该认领，以免发生不安全的自动重放。受影响的活动任务会进入 `needs_review`；其结果包括中断时的状态和代次、`wait` 请求（若有记录），以及每个相关未确认事件的 `event_id`、任务 ID、状态、结果、`claimed_by` 和确认状态。前端仍可通过 `poll` 获取持久化事件，以核对状态。
- 引擎目前依赖 Unix 域套接字，并依靠 Linux 的进程退出信号机制保证直接子进程得到清理；已安装的 Pi 还必须使用与经过测试的 Pi 1.8.x 格式一致的 RPC 协议。它面向受信任的本地用户账户，不适合作为对网络开放的多租户服务。
