import {
  createBashToolDefinition, createEditToolDefinition, createFindToolDefinition, createGrepToolDefinition,
  createLsToolDefinition, createReadToolDefinition, createWriteToolDefinition,
  type ExtensionAPI, type ExtensionContext, type SessionEntry, type ToolDefinition,
} from "@earendil-works/pi-coding-agent";
import { presentResult } from "./task-result.ts";
import { Type } from "typebox";
import { registerWorkerLifecycle, workerPeer } from "./worker-lifecycle.ts";
import { SPECIALIST_ROLES, WRITE_ROLES, delegateTool, delegation, engineClient, isEventId, lastAssistant,
  lockRole, object, requestId, result, send, sendTool, sessionStatusTool, syncHistory, text, unpackEvent,
  workerRole, type EventId } from "./shared.ts";

export default function (pi: ExtensionAPI) {
  const role = workerRole(process.env.DOKANA_IDENTITY);
  const peer = workerPeer();
  // Input-window ownership is connection-bound in the engine. Lifecycle
  // boundaries and every worker RPC (especially send) must share this client.
  const client = engineClient(() => peer);
  const activeClient = registerWorkerLifecycle(pi, client);
  pi.on("session_shutdown", () => client.close());

  if (role !== "alfred") {
    const coding = role ? [createReadToolDefinition, createGrepToolDefinition, createFindToolDefinition,
      createLsToolDefinition].map((create) => create(process.cwd())) : [];
    const writable = WRITE_ROLES.some((candidate) => candidate === role);
    const write = writable ? [createBashToolDefinition, createEditToolDefinition,
      createWriteToolDefinition].map((create) => create(process.cwd())) : [];
    // Workers start with --no-builtin-tools. Register only this role's native tools.
    const tools: ToolDefinition<any, any>[] = [...coding, ...write];
    for (const tool of tools) pi.registerTool(tool);
    pi.registerTool({ ...sendTool,
      description: "Report live progress to your direct parent using your exact current task_id from trusted startup context. Sibling and cross-level task IDs are not authorized. A receipt is not parent action or task completion.",
      async execute(_callId, input, signal) {
        return send(activeClient, input, signal, { ownTask: peer.worker_id });
      },
    });
    lockRole(pi, [...tools.map(({ name }) => name), "send"], role, undefined, peer.worker_id);
    return;
  }

  // Existing engine-launched Alfred tasks still coordinate through wait.
  const acked = new Set<EventId>();

  pi.on("tool_call", (_call, ctx) => {
    // Pi persists the whole assistant message before any tool_call hook, even in a parallel batch.
    const calls = lastAssistant(ctx)?.message.content.filter((part) => part.type === "toolCall");
    if (calls && calls.length > 1 && calls.some(({ name }) => name === "wait")) {
      return { block: true, reason: "wait must be called alone; nothing in this batch was executed" };
    }
  });

  function receipt(entry: SessionEntry | undefined): EventId | undefined {
    const details = entry?.type === "message" && entry.message.role === "toolResult" &&
      entry.message.toolName === "wait" && !entry.message.isError ? object(entry.message.details) : undefined;
    return details?.worker_id === peer.worker_id && isEventId(details.event_id) ? details.event_id : undefined;
  }

  async function ackReceipts(ctx: ExtensionContext, entries: (SessionEntry | undefined)[]) {
    const ids = new Set(entries.map(receipt).filter((id): id is EventId => id !== undefined && !acked.has(id)));
    if (!ids.size) return;
    try {
      syncHistory(ctx);
      for (const event_id of ids) {
        await client.call("ack", { event_id });
        acked.add(event_id);
      }
    } catch (error) {
      ctx.ui.notify(`Dokana wait acknowledgement deferred: ${String(error)}`, "warning");
    }
  }

  pi.on("session_start", async (_event, ctx) => {
    acked.clear();
    await ackReceipts(ctx, ctx.sessionManager.getBranch());
  });
  pi.on("turn_end", async ({ toolResultEntryIds }, ctx) => {
    await ackReceipts(ctx, toolResultEntryIds.map((id) => ctx.sessionManager.getEntry(id)));
  });
  pi.on("agent_settled", async (_event, ctx) => { await ackReceipts(ctx, ctx.sessionManager.getBranch()); });
  lockRole(pi, ["delegate", "wait", "session_status", "send"], role, undefined, peer.worker_id);

  pi.registerTool({ ...delegateTool(SPECIALIST_ROLES),
    description: "Queue new work, continue a stable session with session_id and prompt, or use the legacy same-role completed task_id selector. Use the returned request_id with wait.",
    async execute(callId, input, signal, _update, ctx) {
      const request_id = requestId(ctx, callId, "delegate");
      const params = await delegation(ctx, SPECIALIST_ROLES, input,
        (session_id) => client.call("session_status", { session_id }, signal));
      const reply = object(await client.call("delegate", { request_id, ...params }, signal));
      const task_id = text(reply?.task_id, "task_id"), session_id = text(reply?.session_id, "session_id");
      const returnedRequest = text(reply?.request_id, "request_id");
      if (returnedRequest !== request_id) throw new Error("Dokana: delegate returned a different request_id");
      return result({ task_id, request_id: returnedRequest, session_id });
    },
  });
  pi.registerTool({
    name: "wait", label: "Wait for subtask", executionMode: "sequential",
    description: "Consume a subtask result or yield while waiting. Call alone with the delegate receipt's request_id.",
    parameters: Type.Object({
      request_id: Type.Optional(Type.String({ minLength: 1 })),
      task_id: Type.Optional(Type.String({ minLength: 1 })),
    }, { additionalProperties: false }),
    async execute(_id, { request_id, task_id }, signal, _update, ctx) {
      if (!ctx.sessionManager.getSessionFile()) throw new Error("Dokana wait requires saved Pi history");
      const params: Record<string, unknown> = {};
      if (request_id) params.request_id = text(request_id, "request_id");
      if (task_id) params.task_id = text(task_id, "task_id");
      const reply = await client.call("wait", params, signal);
      const event = unpackEvent(reply);
      if (event) {
        if (ctx.sessionManager.getBranch().some((entry) => receipt(entry) === event.event_id)) {
          return result({ already_delivered: true, event_id: event.event_id, task_id: event.task_id });
        }
        return { ...result({ ...event, result: presentResult(event.status, event.result) }), details: { ...event, worker_id: peer.worker_id } };
      }
      const body = object(reply);
      if (body?.waiting === true && body.terminate === true) return result(body, true);
      if (body?.empty === true) return result(body);
      throw new Error("Dokana: invalid wait reply");
    },
  });
  pi.registerTool({ ...sessionStatusTool,
    description: "Read one stable specialist session by session_id, or omit it to list visible sessions. can_resume is advisory; the engine authorizes each continuation.",
    async execute(_id, { session_id }, signal) {
      return result(await client.call("session_status",
        session_id === undefined ? {} : { session_id: text(session_id, "session_id") }, signal));
    },
  });
  pi.registerTool({ ...sendTool,
    description: "Send a live message to an exact running direct child task, or use your trusted current task_id for a parent uplink. mode steer or follow_up is required. Neither mode cancels tools or expands access.",
    async execute(_id, input, signal) {
      return send(activeClient, input, signal);
    },
  });
}
