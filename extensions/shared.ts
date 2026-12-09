import { closeSync, fsyncSync, openSync, readFileSync } from "node:fs";
import { DeliveryError, failureData, interrupted, isLive, remoteFailure, successReceipt, type FailureDetails } from './live-receipt.ts';
import { createConnection, type Socket } from "node:net";
import { createInterface } from "node:readline";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

export const READ_ONLY_ROLES = ["explorer", "oracle"] as const;
export const WRITE_ROLES = ["low-worker", "medium-worker", "deep-worker", "frontend-worker"] as const;
export const SPECIALIST_ROLES = [...READ_ONLY_ROLES, ...WRITE_ROLES] as const;
const WORKER_ROLES = ["alfred", ...SPECIALIST_ROLES] as const;
export type Role = typeof WORKER_ROLES[number];
type SpecialistRole = typeof SPECIALIST_ROLES[number];

export function workerRole(value: unknown) {
  return WORKER_ROLES.find((role) => role === value);
}

export function delegateTool(roles: readonly SpecialistRole[]) {
  return {
    name: "delegate", label: "Delegate",
    parameters: Type.Object({ role: Type.Union(roles.map((role) => Type.Literal(role))),
      prompt: Type.String({ minLength: 1 }),
      task_id: Type.Optional(Type.String({ minLength: 1, description: "Latest completed task to continue with the same role; omit for new work." })),
    }, { additionalProperties: false }),
  };
}
export async function delegation(ctx: ExtensionContext, roles: readonly SpecialistRole[],
  input: { role: unknown; prompt: unknown; task_id?: unknown }) {
  const identity = roles.find((role) => role === input.role);
  if (!identity) throw new Error(`Dokana: delegate role must be one of ${roles.join(", ")}`);
  const prompt = text(input.prompt, "prompt").trim();
  const task_id = input.task_id === undefined ? undefined : text(input.task_id, "task_id");
  const { resolveModel } = await import("./model-config.ts");
  const { spec } = await resolveModel(ctx, identity);
  return { spec, prompt, ...(task_id === undefined ? {} : { task_id }) };
}
export const statusTool = {
  name: "task_status", label: "Task status",
  parameters: Type.Object({ task_id: Type.Optional(Type.String({ minLength: 1 })) }, { additionalProperties: false }),
};
export const cancelTool = {
  name: "cancel", label: "Cancel task",
  parameters: Type.Object({ task_id: Type.String({ minLength: 1 }) }, { additionalProperties: false }),
};

export const object = (value: unknown): Record<string, unknown> | undefined =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
export function text(value: unknown, field: string): string {
  if (typeof value !== "string" || !value.trim()) throw new Error(`Dokana: ${field} must be a non-empty string`);
  return value;
}
export type EventId = number | string;
export interface TaskEvent { event_id: EventId; task_id: string; status: string; result: unknown; anchor?: string }
export const isEventId = (id: unknown): id is EventId =>
  (typeof id === "number" && Number.isSafeInteger(id)) || (typeof id === "string" && id.length > 0);
export function unpackEvent(reply: unknown): TaskEvent | undefined {
  const body = object(reply);
  if (!body || !Object.hasOwn(body, "event")) return;
  const event = object(body.event);
  if (!event || !isEventId(event.event_id) || !Object.hasOwn(event, "result")) throw new Error("Dokana: invalid event");
  return { event_id: event.event_id, task_id: text(event.task_id, "task_id"), status: text(event.status, "status"),
    result: event.result, anchor: typeof event.anchor === "string" ? event.anchor : undefined };
}

export const result = <T>(details: T, terminate?: boolean) => ({
  content: [{ type: "text" as const, text: JSON.stringify(details) }], details, terminate,
});

export const lastAssistant = (ctx: ExtensionContext) => {
  const entry = ctx.sessionManager.getBranch().findLast((entry) => entry.type === "message" && entry.message.role === "assistant");
  return entry?.type === "message" && entry.message.role === "assistant" ? { id: entry.id, message: entry.message } : undefined;
};
export function requestId(ctx: ExtensionContext, callId: string, name: string): string {
  const assistant = lastAssistant(ctx);
  if (!assistant || !assistant.message.content.some(
    (part) => part.type === "toolCall" && part.id === callId && part.name === name,
  )) throw new Error(`Dokana: ${name} requires a Pi assistant tool call on the current branch`);
  return `${ctx.sessionManager.getSessionId()}:${assistant.id}:${callId}`;
}

export function syncHistory(ctx: ExtensionContext) {
  const file = ctx.sessionManager.getSessionFile();
  if (!file) throw new Error("Dokana requires a saved Pi session (omit --no-session)");
  const fd = openSync(file, "r+");
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

export function lockRole(pi: ExtensionAPI, tools: string[], role: Role | undefined,
  frontendStart?: (ctx: ExtensionContext) => Promise<void>) {
  let prompt: string | undefined;
  const lock = () => pi.setActiveTools(prompt === undefined ? [] : tools);
  pi.on("session_start", async (_event, ctx) => {
    prompt = undefined;
    try {
      lock();
      if (!role) throw new Error("Dokana: invalid or missing DOKANA_IDENTITY");
      const system = text(readFileSync(new URL(`../prompts/${role}.md`, import.meta.url), "utf8"), `${role} prompt`);
      await frontendStart?.(ctx);
      prompt = system;
      lock();
    } catch (error) {
      // Pi reports handler errors but does not stop the session on throw alone.
      prompt = undefined;
      ctx.ui.notify(String(error), "error");
      ctx.shutdown();
      throw error;
    }
  });
  pi.on("session_tree", lock);
  pi.on("input", () => prompt === undefined ? { action: "handled" } : undefined);
  const blockInactive = () => prompt === undefined ? { cancel: true } : undefined;
  pi.on("session_before_compact", blockInactive);
  pi.on("session_before_tree", blockInactive);
  pi.on("before_agent_start", (event, ctx) => {
    if (prompt === undefined) {
      ctx.abort();
      return;
    }
    lock();
    event.systemPromptOptions.selectedTools = pi.getActiveTools();
    return { systemPrompt: prompt };
  });
  pi.on("tool_call", (event) => {
    if (prompt === undefined || event.parentToolCallId || !tools.includes(event.toolName)) {
      return { block: true, reason: "Tool is not permitted in this Dokana role" };
    }
  });
  if (!frontendStart && !tools.includes("bash")) {
    pi.on("user_bash", () => ({ result: {
      output: "Bash is not permitted in this Dokana role", exitCode: 1, cancelled: false, truncated: false,
    } }));
  }
}

export type Peer = { socket: string; token: string } & (
  { kind: "frontend" } | { kind: "worker"; worker_id: string; generation: string }
);
type Params = Record<string, unknown>;
type Pending = { resolve(value: unknown): void; reject(reason: Error): void };
class RemoteError extends Error {
  readonly data?: FailureDetails;
  constructor(error: Record<string, unknown> | undefined) {
    super(typeof error?.message === 'string' ? error.message : 'RPC failed');
    if (error?.code === -32000 && typeof error.message === 'string') this.data = failureData(error.data);
  }
}
const TIMEOUT = 10_000;

function connect({ socket: path, ...hello }: Peer, timeoutMs: number) {
  const socket: Socket = createConnection(path);
  socket.unref();
  const lines = createInterface({ input: socket, crlfDelay: Infinity });
  const pending = new Map<number, Pending>();
  let next = 0;
  let failure: Error | undefined;

  function close(error = new Error("Dokana: engine connection closed")) {
    if (failure) return;
    failure = error;
    lines.close();
    socket.destroy();
    for (const request of pending.values()) request.reject(error);
  }
  socket.on("error", close);
  lines.on("error", close);
  socket.on("close", () => close());
  lines.on("line", (line) => {
    try {
      const response = object(JSON.parse(line));
      if (response?.jsonrpc !== "2.0" || typeof response.id !== "number") throw new Error("Invalid JSON-RPC reply");
      const request = pending.get(response.id);
      if (!request) return;
      if (Object.hasOwn(response, "error")) {
        if (Object.hasOwn(response, 'result')) throw new Error('Ambiguous JSON-RPC reply');
        request.reject(new RemoteError(object(response.error)));
      } else if (Object.hasOwn(response, "result")) request.resolve(response.result);
      else throw new Error("Missing JSON-RPC result");
    } catch (error) { close(new Error(`Dokana: ${error}`)); }
  });

  async function send(method: string, params: Params, writing?: () => void): Promise<unknown> {
    if (failure) throw failure;
    const id = ++next;
    const frame = JSON.stringify({ jsonrpc: "2.0", id, method, params });
    const timer = setTimeout(() => close(new Error(`Dokana: ${method} timed out`)), timeoutMs);
    try {
      return await new Promise((resolve, reject) => {
        pending.set(id, { resolve, reject });
        writing?.();
        socket.write(`${frame}\n`);
      });
    } finally {
      clearTimeout(timer);
      pending.delete(id);
    }
  }
  return { send, close, ready: send("hello", hello) };
}

export function engineClient(discover: () => Peer | Promise<Peer>, timeoutMs = TIMEOUT) {
  let closed = false;
  let connection: Promise<ReturnType<typeof connect>> | undefined;

  return {
    async call(method: string, params: Params = {}, signal?: AbortSignal): Promise<unknown> {
      // New methods are non-replaying by default. Legacy delegate/wait use
      // stable request selectors; status/poll are reads and ack is idempotent.
      const once = !["delegate", "wait", "task_status", "poll", "ack", "cancel"].includes(method);
      let possiblyWritten = false;
      for (let attempt = 0; ; attempt++) {
        if (isLive(method) && (closed || signal?.aborted)) throw interrupted(params.task_id, false);
        signal?.throwIfAborted();
        if (closed) throw new Error(once ? "Dokana: message not sent: client closed" : "Dokana: client closed");
        const opening = connection ??= Promise.resolve().then(discover).then((peer) => {
          if (closed) throw new Error("Dokana: client closed");
          const conn = connect(peer, timeoutMs);
          return conn.ready.then(() => conn, (error) => { conn.close(); throw error; });
        });
        try {
          const conn = await opening;
          signal?.throwIfAborted();
          const reply = await conn.send(method, params, () => { possiblyWritten = true; });
          return isLive(method) ? successReceipt(params.task_id, reply) : reply;
        } catch (error) {
          if (error instanceof DeliveryError) throw error;
          if (error instanceof RemoteError) {
            // A rejected hello must not poison the next call's connection.
            void opening.catch(() => { if (connection === opening) connection = undefined; });
            if (isLive(method)) throw possiblyWritten ? remoteFailure(method, params.task_id, error.data, error.message) : interrupted(params.task_id, false);
            if (once && !possiblyWritten) throw new Error(`Dokana: message not sent: ${error.message}`);
            throw new Error(`Dokana: ${error.message}`);
          }
          if (connection === opening) connection = undefined;
          if (isLive(method)) throw interrupted(params.task_id, possiblyWritten);
          if (once) throw new Error(`Dokana: ${possiblyWritten ? "delivery status unknown; do not retry" : "message not sent"}: ${error}`);
          signal?.throwIfAborted();
          if (attempt) throw error;
          // Replay the same params (including request_id), not a new operation.
        }
      }
    },
    close() {
      closed = true;
      void connection?.then((conn) => conn.close(), () => {});
      connection = undefined;
    },
  };
}
