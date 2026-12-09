# 修改 Dokana 插件后：本地开发、打包与接入 Pi

普通 Pi 使用 `extensions/plugin.ts`，只增加 `delegate`、`task_status` 和 `cancel`，不替换 Pi 的模型、提示词或原有工具，也不增加 `send`/`session_status`。`extensions/frontend.ts` 是专用 Alfred 入口，不能和普通入口在同一会话中加载；它提供稳定 `session_id` 委派/查询和统一的 `send({task_id,message,mode})`。`extensions/worker-bridge.ts` 由引擎启动专员时加载，不需要手动挂载；叶专员仅增加向直属父任务上行的 `send`，保留原有角色工具。本文以普通 Pi 为主，Alfred 的配置和启动方式见[安装包说明](README.md#使用方式)。

需要 Pi 1.8.x（下文按 1.8.0 的 CLI 文档说明），正式归档用于 **Linux x86-64（glibc）**。构建机需要 Rust/Cargo、Node.js/npm 和打包脚本使用的 Bash；使用已解包的归档不需要 Cargo 或再跑 `npm install`。Pi 及模型凭据不随包提供。

## 1. 直接加载源码，先验证改动

修改后，在 **Dokana 仓库根目录**运行：

```sh
repo=$(pwd -P)
cargo build --locked
npm ci --prefix extensions --omit=dev --ignore-scripts
```

若 Cargo 依赖已缓存，也可用 `cargo build --offline --locked`。然后在 **要使用插件的项目目录**启动（沿用上面的 `repo` 变量）：

```sh
DOKANA_ENGINE="$repo/target/debug/dokana-engine" \
  pi -e "$repo/extensions/plugin.ts"
```

`-e` 只对这次启动生效，不写安装设置。若当前项目或用户设置已自动加载另一份 Dokana，可在这次源码测试的命令中加 `--no-extensions`：它禁用自动加载，但仍加载显式 `-e` 的插件。改完 TS 后退出并用同一命令重启；修改 Rust 后先重新构建。仅改 TS 或提示词且已有可用引擎时，不必每次都重编 Rust。

在 Pi 中配置好模型和凭据，再在 `~/.pi/agent/pi-dokana.toml` 为要调用的专员添加模型配置，例如：

```toml
[agents.explorer]
model = "provider/model-id"
thinking = "off"
```

使用 Pi 中实际可用的完整 `provider/model` ID 及该模型支持的思考档位。普通入口不需要 `[agents.alfred]`。引擎启动专员时会从 `PATH` 查找 `pi`；也可将 `DOKANA_PI` 指向所需的 Pi 可执行文件（建议用绝对路径）。

## 2. 生成并检查发布归档

回到 **Dokana 仓库根目录**：

```sh
bash packaging/pack-linux.sh
tar -tzf target/pi-package/pi-dokana-rs-0.1.0.tgz
```

脚本为 `x86_64-unknown-linux-gnu` 构建 release 引擎，按扩展的 npm 锁文件安装运行时依赖 `smol-toml`，在临时目录组装后调用 `npm pack`。如未安装该 Rust target，使用 rustup 的环境可先执行 `rustup target add x86_64-unknown-linux-gnu`；还需能为该目标链接 glibc 程序。构建依赖未缓存时需要访问相应的依赖源。

当前产物是 `target/pi-package/pi-dokana-rs-0.1.0.tgz`，包名和版本取自 [`packaging/package.json`](package.json)。归档应包含 `package/bin/dokana-engine`、`package/extensions/`、`package/prompts/` 和 `package/node_modules/smol-toml/`。新增 TS 文件或提示词时，检查它是否进入 [`pack-linux.sh`](pack-linux.sh) 的显式复制列表及 manifest 的打包范围。不要只拷贝入口文件：扩展需要相邻的 TS 模块及包中 `bin/`、`prompts/` 的相对布局。manifest 只自动加载 `plugin.ts`。

## 3. 挂载到项目，并验证实际加载

在 **要启用 Dokana 的项目根目录**运行，把 `archive` 改成实际归档的绝对路径，解到一个新的、准备长期保留的目录：

```sh
archive=/absolute/path/to/target/pi-package/pi-dokana-rs-0.1.0.tgz
pkg="$PWD/.pi/packages/pi-dokana-rs-0.1.0"
mkdir -p "$pkg"
tar -xzf "$archive" -C "$pkg" --strip-components=1
pi install -l --approve "$pkg"
pi list --approve
pi
```

Pi 的本地包来源是**解包后的目录**，不是 `.tgz`。`-l` 在项目的 `.pi/settings.json` 登记路径，不复制文件，也不改用户全局设置。`--approve` 只为该次命令信任项目资源；普通 `pi` 启动时如果提示，请确认你信任项目和插件后再批准。扩展与 Pi 进程有相同的系统权限。只想试用解包后的插件，可跳过 `install`，运行 `pi -e "$pkg/extensions/plugin.ts"`。

`pi list --approve` 只能确认路径已登记；尚未信任的项目直接运行 `pi list` 可能看不到项目包。实际验证时，启动一个**保存历史的新 Pi 会话**（不用 `--no-session`，也不要续接旧会话），请模型用 `delegate` 委派 `explorer` 做一次只读检查，例如列出项目根目录的文件；用 `task_status` 查询，并确认结果回到发起委派的会话分支。包内引擎和 bridge 默认会自动定位；若之前设置了 `DOKANA_ENGINE` 或 `DOKANA_WORKER_EXTENSION`，先确认它们没有把这次检查指回源码或旧包。没有真实模型凭据时，可从仓库根目录完成第 1 步后运行 `tests/e2e/run.py plugin`：它用本地模拟模型验收源码入口及其委派、状态和结果交付，不检查项目安装登记。详见[端到端测试说明](../tests/e2e/README.md)。

### 隔离验收（不挂载到当前项目）

在仓库运行 `python3 tests/e2e/package_smoke.py`。脚本在 `/tmp` 解开 `git archive HEAD`，实际构建 release 包，然后在独立的临时 HOME 和项目中安装、测试两种入口。它不打包未提交的工作树；依赖需已缓存。用 `--keep` 保留并核对打印的归档路径、提交和 SHA-256。详见[测试说明](../tests/e2e/README.md#isolated-release-package)。

## 4. 更新与卸载

- **源码或临时 `-e` 加载**：退出 Pi，用新的源码或解包路径重新启动即可；不需要执行卸载命令。
- **项目级安装**：先在仓库重新打包（同版本仍产出同名归档），退出正在使用插件的 Pi，再解到一个**不同的新目录**。在同一项目根目录用 `pi uninstall -l --approve "$old_pkg"` 移除旧登记，再用 `pi install -l --approve "$new_pkg"` 登记新目录；两变量分别取旧、新解包目录的绝对路径。这样不会就地覆盖可能仍在运行的引擎，也不会同时登记两个目录。用 `pi list --approve` 确认登记已切换，再按第 3 步用新会话验证。Pi 的 `pi update --extensions` 不会替你重新打包或解压本地归档；即便用 `/reload` 重载扩展，也不会替换已运行的 Rust 守护进程。同一工作目录和 Pi 会话 ID 可能继续连接旧守护进程，验证新引擎或新环境变量时尤其要用新的会话 ID。
- **彻底取消项目挂载**：在安装时的项目根目录运行 `pi uninstall -l --approve "$pkg"`（`uninstall` 是 `remove` 的别名），执行 `pi list --approve` 确认登记消失，再重新启动 Pi。卸载不会删除解包目录、Dokana 任务状态或 Pi 会话记录，也不是停止现有守护进程的命令。若不再需要解包文件，确认不再使用后可另行删除目录。

Pi 1.8.0 随发行版提供的参考章节：`docs/extensions.md`（Extension Locations、Available Imports）、`docs/packages.md`（Install and manage packages、Choose a source、Declare dependencies）、`docs/cli.md`（Package commands）。
