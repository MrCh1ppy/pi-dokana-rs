# Dokana Engine

Dokana 采用厚 Rust 引擎与薄 TypeScript（TS）扩展。Rust 本地守护进程负责通用的任务持久化、进程监督、连接授权、事件交付和会话历史管理，不定义任何业务角色或角色路由。TS 扩展负责 Pi 接入、角色路由、提示词、工具和模型配置。状态按规范化后的工作目录与 Pi 会话 ID 的组合隔离，不在不同机器间协调。

## 构建与测试

需要 Rust/Cargo，以及可通过 `PATH` 找到的 Pi 1.8.x 可执行文件（也可通过 `DOKANA_PI` 指定）。

```sh
cargo build --release
cargo test
```

Rust 测试涵盖幂等委派、工作进程等待与恢复之间的竞态、单事件认领、连接权限与任务归属、取消时隔离旧代次、会话续接、仍有未结子任务时提前完成，以及重启恢复。Pi 端到端测试位于 `tests/e2e/`。

## 七个角色与直接交互

用户直接与 **Alfred** 对话。Alfred 澄清需求，能直接回答时不委派；需要执行已获授权的工作时，直接委派给六个专员中的合适角色，并汇总结果。专员是叶节点，不能再次委派，Alfred 也不能委派给自己。

| 层级 | 角色 ID | 职责 | 可用工具 |
| --- | --- | --- | --- |
| 前台 | `alfred` | 用户对话、需求澄清、工程协调及整合结果 | `delegate`（仅下列六个专员）、`task_status`、`session_status`、`send`、`cancel`、`ls`、`find_exact`、`read`、`bash`（默认只读） |
| 专员 | `explorer` | 查找已有证据、文件和符号 | `read`、`grep`、`find`、`ls`，另加 `send`（仅向直属父任务上行） |
| 专员 | `oracle` | 分析复杂问题、根因、架构与取舍 | `read`、`grep`、`find`、`ls`，另加 `send`（仅向直属父任务上行） |
| 专员 | `low-worker` | 简单、低风险的局部实现或检查 | 四个只读工具，加 `bash`、`edit`、`write`、`send` |
| 专员 | `medium-worker` | 需要较多局部推理的实现或诊断 | 四个只读工具，加 `bash`、`edit`、`write`、`send` |
| 专员 | `deep-worker` | 复杂实现和诊断，如跨模块、并发或持久化问题 | 四个只读工具，加 `bash`、`edit`、`write`、`send` |
| 专员 | `frontend-worker` | 视觉、交互、响应式设计及前端实现 | 四个只读工具，加 `bash`、`edit`、`write`、`send` |

表中列的是模型可调用的工具，不是底层 RPC 方法。前台 Alfred 可用 `ls` 列出工作区目录项，用 `find_exact` 按区分大小写的完整文件名查找文件，用 `read({path})` 读取工作区相对路径所指向的单个 UTF-8 文本文件（最多前 16 KiB），并用 `bash({command, timeout?})` 执行 Shell 命令。`ls`、`find_exact`、`read` 不跟随工作区内的符号链接，结果截断时会注明；`bash` 是 Pi 1.8 的原生 Shell 工具，支持标准 `command` 和可选 `timeout` 参数。Alfred 默认只读，可直接针对环境或局部代码做检查以澄清问题、制定计划或精确委派；较广调查、实质实现和验证默认委派，不重复可靠证据。直接写入必须同时有用户明确授权和具体计划，且不超出授权。讨论、评估、只读调查或计划本身都不是写入许可。专用工作区工具的长度和符号链接限制不适用于原生 bash；只读默认值是行为策略，不是技术沙箱。详见 [Pi 扩展说明](extensions/README.md)。Pi 的手动 `!` 命令仍由用户控制，不是 Alfred 的工具。扩展校验委派目标，并按角色注册或启用工具；引擎只执行通用的连接类型、任务归属与代次检查，不校验业务角色路由。按下文方式启动时，Pi 使用 `--no-approve`，不逐次弹出工具审批；委派给 `deep-worker` 也无需单独审批。这不扩大用户授权：只读任务不得修改状态，允许使用 `bash` 也不意味着可以超出任务范围。这些限制不是操作系统沙箱。

每个角色的系统提示词存放在 [`prompts/`](prompts/) 的 `<角色 ID>.md` 中。扩展在会话启动时从自身目录的上一级读取对应文件；部署时请保留 `extensions/` 与 `prompts/` 的相对位置。提示词缺失或为空时，角色会话启动失败。

## 配置模型与思考档位

在 Pi 中配置好模型与提供商凭据，然后在 `~/.pi/agent/pi-dokana.toml` 中为每个要使用的角色添加 `[agents.<角色 ID>]` 表。每个表必须有两个字符串：`model` 是 Pi 中的完整 `provider/model` ID，`thinking` 必须是 `off`、`minimal`、`low`、`medium`、`high`、`xhigh` 或 `max` 之一，且所选模型必须支持该档位。下例只列出两个角色，将示例 ID 和档位换成实际值，其余角色按上表 ID 添加。旧的 `[agents.jester]` 表不再使用，不能替代 `[agents.alfred]`。不要把凭据写进此文件。

```toml
[agents.alfred]
model = "provider/coordinator-model"
thinking = "high"

[agents.explorer]
model = "provider/search-model"
thinking = "off"
```

TS 扩展在前台 Alfred 启动时和每次委派时读取该文件，按完整 ID 查找模型并检查档位支持情况。Alfred 的配置、认证或档位有误时，前台报错并关闭会话；目标角色的配置有误时，委派在提交给引擎前报错。Rust 不读取 TOML，只按扩展提交的 `spec` 使用 `--model` 和 `--thinking` 启动 Pi，在发送任务提示词前通过 `get_state` 核对实际模型和档位；启动或核对失败时，任务进入 `needs_review`。不会回退到其他配置文件、默认模型或其他档位，工作进程也不会继承前台模型。

## 接入 Pi 扩展

修改插件后，从源码调试到重新打包、挂载、验证和卸载的完整步骤见[插件开发与接入 Pi 指南](packaging/development.md)。

普通 Pi 可在 Linux x86-64（glibc）上安装本地包。运行 `bash packaging/pack-linux.sh` 生成 `target/pi-package/pi-dokana-rs-0.1.0.tgz`，再按 [项目级安装与卸载说明](packaging/README.md) 操作。manifest 只自动加载 `plugin.ts`；包内保留可单独启动的 `frontend.ts`（Alfred）。

如需直接从源码启动 Alfred，完成上述配置后从仓库根目录运行：

```sh
cargo build --offline --locked  # 要求依赖已缓存
npm ci --prefix extensions --omit=dev --ignore-scripts
DOKANA_ENGINE="$PWD/target/debug/dokana-engine" \
  pi --no-extensions --no-builtin-tools --no-mcp --no-approve -e "$PWD/extensions/frontend.ts"
```

上述 Pi 命令通过 `extensions/frontend.ts` 启动 Alfred 的前台交互会话。委派需要保存 Pi 会话，请勿使用 `--no-session`。扩展会按需运行 `dokana-engine serve --cwd PATH --session SESSION_ID`。这条命令会启动或找到对应作用域内独立运行的守护进程，输出一行 JSON 后退出：

```json
{"socket":"/run/user/1000/dokana-….sock","token":"…"}
```

守护进程将 SQLite WAL 日志和私有令牌保存在 `$XDG_STATE_HOME/dokana/<scope>/`（或 `~/.local/state/dokana/<scope>/`）下。套接字权限为 `0600`。请求采用 JSON-RPC 2.0 格式，以换行符分隔。每条连接必须先发送 `hello`：`kind: "frontend"` 使用守护进程令牌；`kind: "worker"` 提供 `worker_id`、`generation`（字符串）及按工作进程 ID 和代次通过 HMAC 派生的令牌。工作进程凭据不能用于认证前端或其他工作进程。

底层 RPC 的 `delegate` 接收 `request_id`、`spec: {identity, model, thinking}`、`prompt` 和可选的 `session_id` 或旧式 `task_id`，不接收业务 `role` 作为委派目标。`identity` 对 Rust 是不透明标识。前端委派还须提供 `anchor` 和 `anchors`，均由扩展根据 Pi 历史生成，不由模型提供。

前端还通过 RPC 调用 `task_status`、`session_status`、`send`、`cancel`、`poll` 和 `ack`。`session_status({session_id})` 返回稳定会话标识、身份、最近/活动任务、状态和 `can_resume`；省略 ID 时列出当前分支可见的会话。`can_resume` 是引擎快照，TS 不会仅因其为 false 而在本地拒绝续接；实际采用最新历史还是重放由引擎授权和历史校验决定。不传 `task_id` 时，前台的 `task_status` 返回 `{running_count,pending_events,tasks:[{task_id,status,accepting_messages,...}]}`，只列出锚点位于当前 Pi 分支上的顶层任务；传入 `task_id` 时也只能查询当前分支可见的任务。工作进程凭据与连接绑定，工作进程的 RPC 状态查询仅限其直接子任务，不代表模型有状态查询工具。单查和列表的每项都有 `accepting_messages`：仅在任务为 running 且对应代次的实时接收窗口开放时为 true。这是查询瞬间的观察，不预留容量；发送仍检查归属、分支、代次、窗口和容量，随后可能返回 `not_sent`。状态查询不包含结果、锚点或代次；结果通过 `poll` 或 `wait` 交付。

## 向运行中的任务发消息

Alfred 使用统一的 `send({task_id,message,mode})`；`mode` 为 `"steer"` 或 `"follow_up"`，不再向模型注册两个重复工具。Steer 用于修正当前工作：Pi 在本轮工具调用结束后、下一次模型推理前交付；它不会中断正在执行的命令或撤销副作用。Follow-up 用于在当前工作及先前指令之后追加信息。前台只能发送到当前分支上属于自己且由该前台连接创建的活动子任务，不改变任务 ID、会话、进程或用户授权范围。

专员通过建立当前激活的同一物理连接发送消息；前台在委派前通过同一连接发布请求锚点。重新连接不会转移已有任务的实时回信地址。Pi 1.8.0 本地回环已验证 `direct`、`sessions`、`backend`、`abort-steer`、`abort-follow-up` 五个 M2 用例；用例说明见[端到端测试](tests/e2e/README.md#m2-acceptance-separate-from-runpy-all)，证据边界见[验证记录](docs/m2-verification.md)。

每个专员也通过 `send` 报告进度，但必须使用启动时可信上下文给出的**当前任务 ID**。引擎把该上行路由到准确的直属父任务；专员没有 `delegate`、`wait`、状态查询、取消或同级访问工具。受管 Alfred 父任务可向直接子任务下行，也可用自己的当前任务 ID 向直属父级上行，仍由引擎逐条授权。

专员到前台的进度通过独立实时轮询注入带任务归属的自定义 Pi 上下文，明确标记为不可信数据，不与终态事件轮询、等待或 ACK 混合。繁忙时遵循所选 steer/follow-up 队列；空闲时只追加上下文，不启动模型回合。轮询使用连接绑定的 epoch 和分支锚点，切分支、fork、导航或断连会轮换 epoch；失败或状态未知时绝不自动重放。已经接受但尚未持久化的繁忙消息会暂时阻止同会话树导航，避免跨分支交付。

原生下行回执 `{task_id,rpc_id,disposition}` 表示 Pi 已入队（`queued`）或输入处理器已处理（`handled`），**不表示模型已读、已执行或已完成**。前台收到的上行使用 `{task_id,delivery_id,disposition}`，不会伪造 `rpc_id`。最终结果仍通过原终态事件交付。引擎拒绝不可见、非活动、等待中和终态任务；Pi 显式拒绝时返回原因。`message not sent` 表示确定未发送；写入后超时或断连则是 `delivery status unknown`，**不要重试**，以免重复执行。不会自动唤醒、续接或重新委派；正常完成后如需继续，请走 `delegate` 续接流程。

调用端无需解析错误文本：Pi 工具失败时读 `result.isError` 和 `result.details.delivery_status`；JSON-RPC 失败时读 `error.data.delivery_status`。两者的失败数据均为 `{delivery_status,task_id?,rpc_id?}`：`not_sent` 表示确定未写入，`refused` 表示 Pi 明确拒绝，`unknown` 表示可能已写入，此时不要重发，先查看任务结果或状态。例：`{"delivery_status":"refused","task_id":"T","rpc_id":"dokana-input-42"}`。`rpc_id` 只表示原生 Pi 输入请求 ID；前台断连时可能未知，不用外层请求 ID 代替。成功回执格式不变。

## 委派与会话续接

Alfred 使用三种互不混用的委派形式：`delegate({role,prompt})` 创建独立专员会话，`delegate({session_id,prompt})` 通过引擎恢复身份后继续稳定会话，`delegate({role,task_id,prompt})` 保留旧式续接。`session_id` 形式不能再传 `role`，`session_id` 与 `task_id` 也不能同时出现。成功回执包含 `task_id`、`request_id`、`session_id`；它表示任务已提交，不代表已完成。专员结果会作为后台消息送回对应 Pi 分支，前台不调用 `wait`。前台只能续接当前 Pi 分支可见的任务；旧的委派式 Alfred 任务不能由前台续接，原任务及历史不迁移。

每轮都有新的 `task_id`、`request_id` 和独立的 Pi 工作进程，旧任务记录不变。续接时新进程载入并追加同一份受管 Pi 历史，文件位于作用域下的 `nodes/<首轮 task_id>.jsonl`。历史缺失或无效时不会用空白历史替代；旧版本中没有受管会话映射的任务记录仍保留，但不能续接。TS 不根据 `can_resume` 自行决定续接方式，最终授权及最新历史/重放选择由引擎完成。

引擎仍接受角色无关的 `spec`。若底层 RPC 提交 `identity: "alfred"` 的任务，工作进程保留 `delegate`、`wait`，并增加 `session_status` 和统一的 `send`，但这不是前台交互路径。在该工作模式下，Alfred 应单独调用 `wait`，可传入本轮委派返回的 `request_id`（推荐，这是稳定的重放键）或 `task_id`，而不是续接时传入的旧 ID；也可以两者都不传，以获取或等待最早尚未确认的子任务。结果未就绪时，`wait` 立即返回 `{waiting:true,terminate:true}`，让 Pi 结束当前运行，不阻塞守护进程的 RPC 连接。使用相同的 `request_id` 重试 `wait` 会返回同一个已持久化的终态事件，即使先前的同步响应丢失也是如此。

守护进程通过 `DOKANA_IDENTITY` 将 `spec.identity` 传给工作进程，并通过 `DOKANA_SOCKET`、`DOKANA_TOKEN`、`DOKANA_WORKER_ID` 和 `DOKANA_GENERATION` 提供连接信息与权限凭据。工作进程禁用扩展自动加载和内置工具，显式加载 `extensions/worker-bridge.ts`。前台默认传入其旁边的 bridge；直接启动引擎时按可执行文件位置查找。需要自定义时可设置 `DOKANA_WORKER_EXTENSION`。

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
