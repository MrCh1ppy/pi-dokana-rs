#!/usr/bin/env bash
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
cd "$repo"
target=x86_64-unknown-linux-gnu
out="$repo/target/pi-package"
mkdir -p "$out"
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT

cargo build --release --locked --target "$target" --target-dir "$repo/target"
mkdir -p "$stage"/{bin,extensions,prompts,node_modules,deps}
install -m 755 "$repo/target/$target/release/dokana-engine" "$stage/bin/"
install -m 644 packaging/package.json "$stage/package.json"
install -m 644 packaging/README.md "$stage/README.md"
install -m 644 extensions/{plugin,frontend,frontend-tasks,frontend-live,worker-bridge,worker-lifecycle,shared,live-receipt,task-result,model-config,workspace-tools}.ts "$stage/extensions/"
install -m 644 prompts/{alfred,explorer,oracle,low-worker,medium-worker,deep-worker,frontend-worker}.md "$stage/prompts/"

# Use the same pinned dependency and lockfile as the source extensions. Stage in
# isolation so npm never picks up repo-local node_modules or other working files.
install -m 644 extensions/package{,-lock}.json "$stage/deps/"
npm ci --prefix "$stage/deps" --omit=dev --ignore-scripts --no-audit --no-fund
mv "$stage/deps/node_modules/smol-toml" "$stage/node_modules/"
rm -r -- "$stage/deps"

cd "$stage"
npm pack --ignore-scripts --pack-destination "$out"
