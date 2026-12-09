import { DeliveryError, interrupted } from './live-receipt.ts';
import { resultText } from "./task-result.ts";
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI, ExtensionContext, SessionEntry } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";
import { SPECIALIST_ROLES, cancelTool, delegateTool, delegation, engineClient, object, requestId, result,
  statusTool, syncHistory, text, unpackEvent, type Peer, type TaskEvent } from "./shared.ts";

const REQUEST = "dokana:request", RESULT = "dokana:result";

function discover(ctx: ExtensionContext): Promise<Peer> {
  const bundled = fileURLToPath(new URL("../bin/dokana-engine", import.meta.url));
  const engine = process.env.DOKANA_ENGINE || (existsSync(bundled) ? bundled : "dokana-engine");
  const bridge = process.env.DOKANA_WORKER_EXTENSION ?? fileURLToPath(new URL("./worker-bridge.ts", import.meta.url));
  const child = spawn(engine,
    ["serve", "--cwd", ctx.cwd, "--session", ctx.sessionManager.getSessionId()],
    { cwd: ctx.cwd, detached: true, stdio: ["ignore", "pipe", "ignore"],
      env: { ...process.env, DOKANA_WORKER_EXTENSION: bridge } });
  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  return new Promise((resolve, reject) => {
    let done = false;
    function finish() {
      if (done) return;
      done = true;
      clearTimeout(timer);
      lines.close();
      child.stdout.destroy();
      child.unref();
    }
    const timer = setTimeout(() => {
      reject(new Error("Dokana: timed out waiting for engine discovery"));
      child.kill();
      finish();
    }, 10_000);
    child.once("error", (error) => { reject(error); finish(); });
    lines.once("error", (error) => { reject(error); finish(); });
    lines.once("close", () => {
      reject(new Error("Dokana: engine exited without a discovery line"));
      finish();
    });
    lines.once("line", (line) => {
      try {
        const address = object(JSON.parse(line));
        resolve({ kind: "frontend", socket: text(address?.socket, "socket"), token: text(address?.token, "token") });
      } catch { reject(new Error("Dokana: invalid engine discovery line")); }
      finish();
    });
  });
}

function marker(entry: SessionEntry, session: string) {
  const data = entry.type === "custom" && entry.customType === REQUEST ? object(entry.data) : undefined;
  return data?.session === session ? data : undefined;
}
function delivery(entry: SessionEntry, session: string) {
  const data = entry.type === "custom_message" && entry.customType === RESULT ? object(entry.details) : undefined;
  return data?.session === session ? data : undefined;
}
function branchTasks(ctx: ExtensionContext) {
  const manager = ctx.sessionManager, session = manager.getSessionId(), branch = manager.getBranch();
  const anchors = new Set(branch.filter((entry) => marker(entry, session)).map(({ id }) => id));
  const tasks = new Set<string>();
  for (const entry of branch) {
    const data = entry.type === "message" && entry.message.role === "toolResult" &&
      !entry.message.isError && entry.message.toolName === "delegate" ? object(entry.message.details) : delivery(entry, session);
    if (data?.session === session && typeof data.anchor === "string" && anchors.has(data.anchor) &&
        typeof data.task_id === "string") tasks.add(data.task_id);
  }
  return { anchors, tasks };
}

type Front = {
  ctx: ExtensionContext;
  client: ReturnType<typeof engineClient>;
  timer?: ReturnType<typeof setInterval>;
  polling?: boolean;
  deferred?: TaskEvent;
  error?: string;
};

export function registerFrontendTasks(pi: ExtensionAPI, { specialistMessages = false,
  createClient = (ctx: ExtensionContext) => engineClient(() => discover(ctx)) } = {}) {
  let active: Front | undefined;

  function close() {
    if (!active) return;
    clearInterval(active.timer);
    active.client.close();
    active = undefined;
  }

  function start(ctx: ExtensionContext) {
    close();
    if (!ctx.sessionManager.getSessionFile()) return;
    const front: Front = { ctx, client: createClient(ctx) };
    active = front;
    front.timer = setInterval(() => void poll(front), 500);
    front.timer.unref();
  }

  async function poll(front: Front) {
    const { ctx, client } = front, manager = ctx.sessionManager;
    if (active !== front || front.polling || front.deferred || !ctx.isIdle()) return;
    const { anchors } = branchTasks(ctx);
    if (!anchors.size) return;
    const session = manager.getSessionId(), leaf = manager.getLeafId();
    front.polling = true;
    try {
      // ponytail: scan the unacked cursor stream; a server-side branch filter would avoid scanning sibling events.
      let cursor = 0;
      for (;;) {
        const reply = await client.call("poll", { anchor: cursor });
        if (active !== front || !ctx.isIdle() || manager.getLeafId() !== leaf) return;
        const event = unpackEvent(reply);
        if (!event) {
          if (object(reply)?.empty !== true) throw new Error("Dokana: invalid poll reply");
          break;
        }
        if (typeof event.event_id !== "number" || event.event_id <= cursor) throw new Error("Dokana: invalid poll cursor");
        cursor = event.event_id;
        if (manager.getEntries().some((entry) => delivery(entry, session)?.event_id === event.event_id)) {
          // Reconnection after Pi wrote the delivery but before the daemon recorded ack.
          syncHistory(ctx);
          await client.call("ack", { event_id: event.event_id });
        } else if (event.anchor && anchors.has(event.anchor)) {
          const triggerTurn = !!ctx.model && (ctx.mode === "tui" || ctx.mode === "rpc");
          const details = { ...event, session };
          const body = resultText(event.status, event.result);
          pi.sendMessage({ customType: RESULT, display: true, details,
            content: `Task ${event.task_id} ${event.status}:\n${body}` }, { triggerTurn });
          // Pi is normally busy synchronously. Inside agent_settled, Pi can defer the start.
          if (triggerTurn && ctx.isIdle()) front.deferred = event;
          break; // Confirm the actual entry before ack, not sendMessage's void return.
        }
      }
      front.error = undefined;
    } catch (error) {
      const message = String(error);
      if (active === front && front.error !== message) ctx.ui.notify(message, "error");
      front.error = message;
    } finally {
      front.polling = false;
    }
  }

  pi.on("session_shutdown", close);
  const guard = () => active?.deferred ? { cancel: true } : undefined;
  pi.on("session_before_tree", guard);
  pi.on("session_before_switch", guard);
  pi.on("session_before_fork", guard);
  pi.on("before_agent_start", (event) => {
    if (active?.deferred && event.messageType === "custom" && event.message.customType === RESULT &&
        object(event.message.details)?.event_id === active.deferred.event_id) active.deferred = undefined;
  });

  function clientFor(ctx: ExtensionContext) {
    if (!active || active.ctx.sessionManager.getSessionId() !== ctx.sessionManager.getSessionId()) {
      throw new Error("Dokana requires a saved Pi session (omit --no-session)");
    }
    return active.client;
  }

  pi.registerTool({ ...delegateTool(SPECIALIST_ROLES), executionMode: "sequential",
    description: "Queue work for a specialist. New task: pass only role and prompt. Do not include task_id. Continue a task: also pass the actual task_id returned for the latest completed task with the same role on this branch. Never use a placeholder. Results arrive as background messages.",
    async execute(callId, input, signal, _update, ctx) {
      const client = clientFor(ctx), manager = ctx.sessionManager, session = manager.getSessionId();
      const request_id = requestId(ctx, callId, "delegate");
      const params = await delegation(ctx, SPECIALIST_ROLES, input);
      signal?.throwIfAborted();
      if (params.task_id !== undefined && !branchTasks(ctx).tasks.has(params.task_id)) {
        throw new Error("Dokana: task is not on this branch");
      }
      let anchor = manager.getBranch().find((entry) => marker(entry, session)?.request_id === request_id)?.id;
      if (!anchor) {
        pi.appendEntry(REQUEST, { session, request_id });
        anchor = manager.getLeafId() ?? undefined;
      }
      if (!anchor) throw new Error("Dokana: could not record branch anchor");
      syncHistory(ctx);
      const { anchors } = branchTasks(ctx);
      const reply = object(await client.call("delegate", { request_id, ...params, anchor, anchors: [...anchors] }, signal));
      const task_id = text(reply?.task_id, "task_id");
      return { ...result({ task_id, request_id }), details: { task_id, request_id, session, anchor } };
    },
  });
  pi.registerTool({ ...statusTool,
    description: "Read a lightweight status summary for one task or all known tasks on the current branch. accepting_messages is a live snapshot, not reserved capacity. Results arrive separately as background messages. 严禁使用该工具进行忙等待",
    async execute(_id, { task_id }, signal, _update, ctx) {
      const client = clientFor(ctx), { tasks, anchors } = branchTasks(ctx);
      if (task_id !== undefined) {
        if (!tasks.has(task_id)) throw new Error("Dokana: task is not on this branch");
        return result(await client.call("task_status", { task_id, anchors: [...anchors] }, signal));
      }
      return result(await client.call("task_status", { anchors: [...anchors] }, signal));
    },
  });
  pi.registerTool({ ...cancelTool,
    description: "Request cancellation of a task on the current branch.",
    async execute(callId, { task_id }, signal, _update, ctx) {
      const client = clientFor(ctx);
      if (!branchTasks(ctx).tasks.has(task_id)) throw new Error("Dokana: task is not on this branch");
      return result(await client.call("cancel", { task_id, request_id: requestId(ctx, callId, "cancel") }, signal));
    },
  });
  if (specialistMessages) {
    for (const { name, label, description } of [
      { name: "steer", label: "Steer specialist",
        description: "Queue an authorized correction for a running specialist task on this branch, after its current assistant turn and tool calls and before its next model call. This does not cancel an in-flight tool or undo changes." },
      { name: "follow_up", label: "Follow up with specialist",
        description: "Queue authorized additional work for a running specialist task on this branch, to be delivered after its current work and any steering messages. For a completed task, use delegate with its latest completed task_id and the same role instead." },
    ] as const) {
      pi.registerTool({ name, label, description,
        parameters: Type.Object({ task_id: Type.String({ minLength: 1 }), message: Type.String({ minLength: 1 }) },
          { additionalProperties: false }),
        async execute(_callId, input, signal, _update, ctx) {
          let submitted = false;
          try {
            const client = clientFor(ctx), { anchors } = branchTasks(ctx);
            const task_id = text(input.task_id, "task_id"), message = text(input.message, "message");
            signal?.throwIfAborted();
            syncHistory(ctx);
            submitted = true;
            return result(await client.call(name, { task_id, message, anchors: [...anchors] }, signal));
          } catch (error) {
            const failure = error instanceof DeliveryError ? error : interrupted(input.task_id, submitted);
            return { isError: true, content: [{ type: 'text' as const, text: failure.message }], details: failure.details };
          }
        },
      });
    }
  }
  return { start, close };
}
