# Pi extensions

From the repository root, run `npm ci --prefix extensions --omit=dev --ignore-scripts` before launching Pi. For offline deployment, run that step while staging the release and ship `extensions/` (including its local `node_modules/smol-toml`) alongside `prompts/`. No global npm package or Rust config command is used.

`frontend.ts` runs Alfred as the user-facing coordinator, with `delegate` (six specialists only), `task_status`, and `cancel`. Results arrive as background messages in the requesting Pi branch. `worker-bridge.ts` retains the specialist permissions and the `delegate`/`wait` tools for engine-launched Alfred workers; the frontend does not launch Alfred as a worker.

The extensions read `$HOME/.pi/agent/pi-dokana.toml` at Alfred frontend startup (`[agents.alfred]`) and when resolving a delegated specialist, without falling back to another file, model, or thinking level. Run `node --test extensions/tests/model-config.test.ts` on Node 22.18+ to check config parsing.
