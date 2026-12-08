// Run with Node >=22.15: node --experimental-strip-types --test tests/frontend-viewer.test.mjs
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { registerHooks } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

// No Pi or npm install is required. Only tool parameter schemas use TypeBox.
const hook = registerHooks({ resolve(specifier, context, next) {
  return specifier === "typebox" ? { shortCircuit: true,
    url: "data:text/javascript,export const Type = new Proxy({}, { get: () => value => value });" }
    : next(specifier, context);
} });
const { default: frontend } = await import("../extensions/frontend.ts");
hook.deregister();

const zellij = `#!/usr/bin/env node
const { spawn } = require('node:child_process');
const { appendFileSync, readFileSync } = require('node:fs');
const args = process.argv.slice(2);
const mode = readFileSync(process.env.FIXTURE_MODE, 'utf8');
if (args[0] !== '--session' || args[1] !== 'z-test' || args[2] !== 'action') process.exit(2);
const [action, ...options] = args.slice(3);
appendFileSync(process.env.FIXTURE_CLI, JSON.stringify(args) + '\\n');
if (action === 'new-pane' && options[0] === '--help') {
  console.log(mode === 'old' ? '--close-on-exit --tab-id' : '--no-focus --close-on-exit --tab-id');
} else if (action === 'list-panes' && options[0] === '--json') {
  console.log(JSON.stringify([{ id: 4, is_plugin: mode === 'no-id', exited: false, tab_id: 12 }]));
} else if (action === 'new-pane') {
  const at = options.indexOf('--');
  if (at < 0 || !options.includes('--no-focus') || options[options.indexOf('--tab-id') + 1] !== '12') process.exit(2);
  const child = spawn(options[at + 1], options.slice(at + 2), { stdio: 'ignore',
    env: { ...process.env, ZELLIJ_PANE_ID: mode === 'mismatch' ? '81' : '80' } });
  appendFileSync(process.env.FIXTURE_PANES, String(child.pid) + '\\n');
  child.unref();
  setTimeout(() => console.log('terminal_80'), mode === 'delayed' ? 2000 : 100);
} else process.exit(2);
`;

const engine = `#!/usr/bin/env node
const { appendFileSync, readFileSync, statSync, unlinkSync } = require('node:fs');
const [, , arg, ...args] = process.argv;
if (arg === 'serve') console.log(JSON.stringify({ socket: process.env.FIXTURE_RPC, token: 'frontend-secret' }));
else if (arg === 'watch') {
  const file = args[args.indexOf('--viewer-credential-file') + 1];
  const token = readFileSync(file, 'utf8');
  const mode = statSync(file).mode & 0o777;
  unlinkSync(file);
  appendFileSync(process.env.FIXTURE_WATCH, JSON.stringify({ args, pid: process.pid, token, mode,
    frontend: process.env.DOKANA_TOKEN }) + '\\n');
  setInterval(() => {}, 1000);
} else process.exit(2);
`;

async function until(check, description) {
  for (let n = 0; n < 240; n++) {
    const result = await check();
    if (result) return result;
    await sleep(20);
  }
  assert.fail(`timed out waiting for ${description}`);
}

async function log(file) {
  return (await readFile(file, "utf8").catch(() => "")).trim().split("\n").filter(Boolean).map(JSON.parse);
}

async function fixture(t) {
  const cwd = await mkdtemp(join(tmpdir(), "dokana-front-test-"));
  const env = { ...process.env };
  const path = (name) => join(cwd, name);
  Object.assign(process.env, {
    PATH: `${cwd}:${env.PATH}`, DOKANA_ENGINE: path("dokana-engine"), DOKANA_TOKEN: "frontend-inherited",
    ZELLIJ: "0", ZELLIJ_SESSION_NAME: "z-test", ZELLIJ_PANE_ID: "4", FIXTURE_MODE: path("mode"), FIXTURE_RPC: path("rpc"),
    FIXTURE_CLI: path("cli"), FIXTURE_PANES: path("panes"), FIXTURE_WATCH: path("watch"),
  });
  await Promise.all([writeFile(path("zellij"), zellij, { mode: 0o700 }),
    writeFile(path("dokana-engine"), engine, { mode: 0o700 }), writeFile(path("mode"), "ok"), writeFile(path("session"), "")]);
  const scopes = [], revokes = [], clients = new Set();
  let onScope, onDelegate;
  const server = createServer((socket) => {
    clients.add(socket);
    socket.on("error", () => {});
    socket.on("close", () => clients.delete(socket));
    let authorized = false;
    createInterface({ input: socket }).on("error", () => {}).on("line", async (line) => {
      const { id, method, params } = JSON.parse(line);
      let result, error;
      if (method === "hello") {
        authorized = params.role === "frontend" && params.token === "frontend-secret";
        result = { ok: authorized };
      } else if (!authorized) error = { message: "not authenticated" };
      else if (method === "viewer_scope") {
        scopes.push(params);
        const token = `test-viewer-${scopes.length}`;
        await onScope?.(params);
        result = { token, expires_in: 600 };
      } else if (method === "viewer_revoke") {
        revokes.push(params);
        result = { revoked: true };
      } else if (method === "delegate") {
        await onDelegate?.();
        result = { task_id: "t1" };
      } else if (method === "poll") result = { empty: true };
      else error = { message: `unexpected ${method}` };
      if (!socket.destroyed) socket.write(`${JSON.stringify({ jsonrpc: "2.0", id, ...(error ? { error } : { result }) })}\n`);
    });
  });
  await new Promise((resolve) => server.listen(path("rpc"), resolve));

  const events = new Map(), commands = new Map(), tools = new Map(), notices = [];
  let branch = [], session = "test-session";
  const ctx = { cwd, isIdle: () => false, ui: { notify: (...args) => notices.push(args) },
    sessionManager: { getSessionId: () => session, getSessionFile: () => path("session"), getBranch: () => branch,
      getLeafId: () => branch.at(-1)?.id } };
  frontend({ on(name, fn) { events.set(name, [...events.get(name) ?? [], fn]); },
    setActiveTools() {}, registerCommand: (name, command) => commands.set(name, command),
    registerTool: (tool) => tools.set(tool.name, tool),
    appendEntry: (customType, data) => branch.push({ type: "custom", id: "new-anchor", customType, data }),
  });
  const emit = async (name) => { for (const fn of events.get(name) ?? []) await fn({ type: name }, ctx); };
  const open = () => commands.get("alfred").handler("", ctx);
  t.after(async () => {
    await emit("session_shutdown");
    for (const { pid } of await log(path("watch"))) { try { process.kill(pid, "SIGKILL"); } catch {} }
    for (const pid of await log(path("panes"))) { try { process.kill(pid, "SIGTERM"); } catch {} }
    for (const socket of clients) socket.destroy();
    await new Promise((resolve) => server.close(resolve));
    for (const name of Object.keys(process.env)) if (!Object.hasOwn(env, name)) delete process.env[name];
    Object.assign(process.env, env);
    await rm(cwd, { recursive: true, force: true });
  });
  return { ctx, scopes, revokes, emit, open, notices, path,
    setMode: (mode) => writeFile(path("mode"), mode),
    branch: (...ids) => { branch = ids.map((id) => ({ type: "custom", id, customType: "dokana:request", data: { session } })); },
    switchSession: () => { session = "replacement-session"; branch = []; },
    useAssistantCall: () => branch.push({ type: "message", id: "assistant", message: { role: "assistant",
      content: [{ type: "toolCall", id: "call", name: "delegate" }] } }),
    delegate: () => tools.get("delegate").execute("call", { prompt: "hi", anchors: ["untrusted"] }, undefined, undefined, ctx),
    onScope: (fn) => { onScope = fn; }, onDelegate: (fn) => { onDelegate = fn; },
  };
}

test("serialized authenticated scope updates do not block delegation or survive shutdown", async (t) => {
  const f = await fixture(t);
  f.branch("A");
  let release;
  const blocked = new Promise((resolve) => { release = resolve; });
  f.onScope(({ anchors }) => anchors[0] === "A" && blocked);
  delete process.env.ZELLIJ;
  await f.emit("session_start");
  await until(() => f.scopes.length === 1, "initial grant");
  try {
    f.branch("B");
    await f.emit("session_tree");
    f.useAssistantCall();
    assert.equal((await f.delegate()).details.anchor, "new-anchor");
    assert.deepEqual(f.scopes, [{ anchors: ["A"] }]);
  } finally { release(); }
  await until(() => f.scopes.length === 2, "latest branch grant");
  f.branch();
  await f.emit("session_tree");
  await until(() => f.scopes.length === 3, "empty branch revocation");
  await f.emit("session_shutdown");
  assert.deepEqual(f.scopes, [{ anchors: ["A"] }, { anchors: ["B", "new-anchor"] }, { anchors: [] }]);
  assert.deepEqual(f.revokes, [{}]);
  assert.equal((await log(f.path("cli"))).length, 0);
});

test("capability failure and mismatched pane ID never start a viewer; retries deduplicate and reopen", async (t) => {
  const f = await fixture(t);
  f.branch("A");
  await f.emit("session_start");
  for (const [n, mode] of ["old", "no-id", "mismatch"].entries()) {
    await f.setMode(mode);
    await f.open();
    await until(() => f.notices.length === n + 1, `${mode} warning`);
    assert.equal((await log(f.path("watch"))).length, 0);
    assert.equal((await log(f.path("panes"))).length, mode === "mismatch" ? 1 : 0);
  }
  await f.setMode("ok");
  await Promise.all([f.open(), f.open(), f.open()]);
  const [first] = await until(async () => (await log(f.path("watch"))).length && log(f.path("watch")), "verified viewer");
  assert.deepEqual(first.args, ["--cwd", f.ctx.cwd, "--session", "test-session", "--viewer-credential-file", first.args.at(-1)]);
  assert.equal(first.token, "test-viewer-1");
  assert.equal(first.mode, 0o600);
  assert.equal(first.frontend, undefined);
  assert(!first.args.includes(first.token));
  const assertOne = async (n) => assert.equal((await log(f.path("panes"))).length, n);
  await f.open();
  await assertOne(2);
  f.branch("B");
  await f.emit("session_tree");
  const [, second] = await until(async () => (await log(f.path("watch"))).length === 2 && log(f.path("watch")), "updated grant in same pane");
  assert.equal(second.token, "test-viewer-2");
  await assertOne(2);
  const [, actualPane] = await log(f.path("panes"));
  process.kill(actualPane, "SIGHUP");
  await until(() => {
    try { process.kill(second.pid, 0); } catch (e) { return e.code === "ESRCH"; }
  }, "closed pane stopped watch");
  await Promise.all([f.open(), f.open()]);
  const [, , reopened] = await until(async () => (await log(f.path("watch"))).length === 3 && log(f.path("watch")), "viewer reopened");
  assert.equal(reopened.token, "test-viewer-3");
  await assertOne(3);
  await f.emit("session_shutdown");
  assert.deepEqual(f.scopes.at(-1), { anchors: ["B"] });
  assert.deepEqual(f.revokes, [{}]);
  const launches = (await log(f.path("cli"))).filter((args) => args[3] === "new-pane" && !args.includes("--help"));
  assert(launches.every((args) => args.includes("--no-focus") && !args.includes("--anchor") && !args.join(" ").includes("test-viewer-")));
});

test("a successful delegation opens the viewer asynchronously even while its grant is pending", async (t) => {
  const f = await fixture(t);
  await f.emit("session_start");
  f.useAssistantCall();
  let release;
  const grant = new Promise((resolve) => { release = resolve; });
  f.onScope(({ anchors }) => anchors.length && grant);
  try {
    assert.equal((await f.delegate()).details.task_id, "t1");
    await until(() => f.scopes.length === 1, "pending authorization");
    assert.equal((await log(f.path("watch"))).length, 0);
  } finally { release(); }
  const [watch] = await until(async () => (await log(f.path("watch"))).length === 1 && log(f.path("watch")), "automatic viewer");
  assert.equal(watch.token, "test-viewer-1");
  assert.deepEqual(f.scopes, [{ anchors: ["new-anchor"] }]);
});

test("late delegate/CLI callbacks cannot attach a pane to a replacement Pi session", async (t) => {
  const f = await fixture(t);
  f.branch("A");
  await f.emit("session_start");
  await until(() => f.scopes.length === 1, "initial grant");
  await f.setMode("delayed");
  await f.open();
  await until(async () => (await log(f.path("panes"))).length === 1, "in-flight pane");
  f.useAssistantCall();
  let entered, release;
  const running = new Promise((resolve) => { entered = resolve; });
  f.onDelegate(() => new Promise((resolve) => { release = resolve; entered(); }));
  const delegation = assert.rejects(f.delegate());
  await running;
  const shutdown = f.emit("session_shutdown");
  f.switchSession();
  await f.emit("session_start");
  release();
  await Promise.all([shutdown, delegation]);
  assert.deepEqual(f.scopes.at(-1), { anchors: ["A", "new-anchor"] });
  assert.deepEqual(f.revokes, [{}]);
  assert.equal((await log(f.path("watch"))).length, 0);
  assert.equal((await log(f.path("panes"))).length, 1);
  assert.equal(f.notices.length, 0);
});
