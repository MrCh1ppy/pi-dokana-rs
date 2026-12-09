import { resultText } from "./task-result.ts";
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI, ExtensionContext, SessionEntry } from "@earendil-works/pi-coding-agent";
import { FrontendLive, type FrontendLiveOptions } from "./frontend-live.ts";
import { SPECIALIST_ROLES, cancelTool, delegateTool, delegation, engineClient, object, requestId, result,
  send, sendTool, sessionStatusTool, statusTool, syncHistory, text, unpackEvent, type Peer, type TaskEvent } from "./shared.ts";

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

type LiveController = Pick<FrontendLive, "start" | "rotate" | "close" | "hasPending" | "delegate">;
type Front = {
  ctx: ExtensionContext;
  client: ReturnType<typeof engineClient>;
  live?: LiveController;
  timer?: ReturnType<typeof setInterval>;
  polling?: boolean;
  deferred?: TaskEvent;
  error?: string;
};

export function registerFrontendTasks(pi: ExtensionAPI, {
  createClient = (ctx: ExtensionContext) => engineClient(() => discover(ctx)),
  liveUplink = true,
  coordinatorTools = true,
  createLive = (options: FrontendLiveOptions): LiveController => new FrontendLive(pi, options),
} = {}) {
  let active: Front | undefined;

  function close() {
    if (!active) return;
    const front = active;
    active = undefined;
    clearInterval(front.timer);
    front.live?.close();
    front.client.close();
  }

  function start(ctx: ExtensionContext) {
    close();
    if (!ctx.sessionManager.getSessionFile()) return;
    const front: Front = { ctx, client: createClient(ctx) };
    active = front;
    if (liveUplink) {
      front.live = createLive({ ctx, client: front.client, anchors: () => branchTasks(ctx).anchors });
      front.live.start();
    }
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
  const rotate = () => active?.live?.rotate();
  pi.on("session_tree", rotate);
  pi.on("session_before_tree", rotate);
  pi.on("session_before_switch", rotate);
  pi.on("session_before_fork", rotate);
  const guard = () => active?.deferred ? { cancel: true } : undefined;
  pi.on("session_before_tree", () => active?.deferred || active?.live?.hasPending() ? { cancel: true } : undefined);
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
    description: "Queue specialist work. New session: role and prompt only. Continue a stable session: session_id and prompt only; the recorded role is recovered with session_status. Legacy continuation: the same role, latest completed task_id, and prompt. Selectors never grant cross-branch access. Results arrive as background messages.",
    async execute(callId, input, signal, _update, ctx) {
      const client = clientFor(ctx), manager = ctx.sessionManager, session = manager.getSessionId();
      const request_id = requestId(ctx, callId, "delegate");
      const params = await delegation(ctx, SPECIALIST_ROLES, input, async (session_id) =>
        client.call("session_status", { session_id, anchors: [...branchTasks(ctx).anchors] }, signal));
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
      if (active?.client !== client) throw new Error("Dokana: frontend session changed");
      const request = { request_id, ...params, anchor, anchors: [...anchors] };
      const reply = object(active.live ? await active.live.delegate(anchor, request, signal) :
        await client.call("delegate", request, signal));
      const task_id = text(reply?.task_id, "task_id"), session_id = text(reply?.session_id, "session_id");
      const returnedRequest = text(reply?.request_id, "request_id");
      if (returnedRequest !== request_id) throw new Error("Dokana: delegate returned a different request_id");
      const receipt = { task_id, request_id: returnedRequest, session_id };
      return { ...result(receipt), details: { ...receipt, session, anchor } };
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
  if (coordinatorTools) pi.registerTool({ ...sessionStatusTool,
    description: "Read one visible stable specialist session by session_id, or omit it to list sessions on this branch. Identity and can_resume are snapshots; delegation remains engine-authoritative.",
    async execute(_id, { session_id }, signal, _update, ctx) {
      const client = clientFor(ctx), { anchors } = branchTasks(ctx);
      const params = { ...(session_id === undefined ? {} : { session_id: text(session_id, "session_id") }),
        anchors: [...anchors] };
      return result(await client.call("session_status", params, signal));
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
  if (coordinatorTools) pi.registerTool({ ...sendTool,
    description: "Send a live message to an exact running specialist task on this branch. mode steer applies before the next model call; follow_up is ordered after current work and steering. Neither mode cancels tools, expands authorization, or wakes a waiting/finished task. queued or handled is not model execution.",
    async execute(_callId, input, signal, _update, ctx) {
      return send(() => clientFor(ctx), input, signal, {
        anchors: [...branchTasks(ctx).anchors], beforeSend: () => syncHistory(ctx),
      });
    },
  });
  return { start, close };
}
