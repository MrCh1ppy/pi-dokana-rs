# Pi extensions

From the repository root, run `npm ci --prefix extensions --omit=dev --ignore-scripts` before launching Pi. For offline deployment, run that step while staging the release and ship `extensions/` (including its local `node_modules/smol-toml`) alongside `prompts/`. No global npm package or Rust config command is used.

The extensions read `$HOME/.pi/agent/pi-dokana.toml` at Jester startup and when resolving a delegated role, without falling back to another file, model, or thinking level. Run `node --test extensions/tests/model-config.test.ts` on Node 22.18+ to check config parsing.
