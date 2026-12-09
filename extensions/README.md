# Pi extensions

For the self-contained Linux x86-64 (glibc) package, see [local Pi installation](../packaging/README.md). When running directly from the source tree, run `npm ci --prefix extensions --omit=dev --ignore-scripts` before launching Pi.

Choose one frontend entry per Pi session:

- **Ordinary Pi:** `pi -e /absolute/path/to/extensions/plugin.ts`. Adds only `delegate` (six specialists only), `task_status`, and `cancel`. Pi retains its model, thinking level, prompts, configured tools (including any native `ls`), other extensions, and tool approval settings. No `[agents.alfred]` table is needed.
- **Alfred:** `frontend.ts` is the dedicated coordinator entry. It selects Alfred's model and prompt and limits the model to `delegate`, `task_status`, `cancel`, `ls`, `find_exact`.

Both entries use the same saved-session task lifecycle. Without saved history (`--no-session`), the Dokana task tools report an error when used. Results arrive as background messages on the requesting Pi branch; undelivered results remain pending until the owning branch is active. The frontend acknowledges results after they are recorded in Pi history and can acknowledge them after reconnecting without displaying them again. `worker-bridge.ts` is for engine-launched workers only. It retains the specialist permissions and the `delegate`/`wait` tools for engine-launched Alfred workers; neither frontend launches Alfred as a worker.

The frontend uses `DOKANA_ENGINE` if set, otherwise the package's `bin/dokana-engine` if present, or `dokana-engine` on `PATH` for source use. It passes the adjacent `worker-bridge.ts` by default and preserves an explicit `DOKANA_WORKER_EXTENSION`. A directly invoked engine can locate the bridge relative to its executable in the package or the standard Cargo build layout. The engine also needs Pi on `PATH` or via `DOKANA_PI`.

`ls({path?})` lists one workspace-relative directory (default: root). It returns workspace-relative path strings without trailing slashes in `file` and `dir` arrays (both always present), plus `link` and `other` arrays when applicable. It reports `truncated` and includes `limits` when truncated. `find_exact({name})` returns workspace-relative paths to regular files with that exact, case-sensitive basename. It rejects paths and wildcards, and errors on zero matches. Neither tool follows symlinks or reads file contents. Both require Linux with `/proc/self/fd` for directory-descriptor traversal. Results report truncation and its reasons: at most 100 entries and 16 KiB of encoded entry data, at most 50,000 scanned entries, and search depth at most 64 directory levels. Names that are not valid UTF-8 cannot be returned; listings and searches that skip such directories report incomplete coverage. These are local tools, not an OS sandbox.

If running from an unpacked copy, see the [development guide](../packaging/development.md#4-更新与卸载) for updating it.

The extensions read `$HOME/.pi/agent/pi-dokana.toml` at Alfred frontend startup (`[agents.alfred]`) and when resolving a delegated specialist, without falling back to another file, model, or thinking level. Run `node --test extensions/tests/model-config.test.ts` on Node 22.18+ to check config parsing.
