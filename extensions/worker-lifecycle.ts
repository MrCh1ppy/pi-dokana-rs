import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { engineClient, object, text, type Peer } from "./shared.ts";

export const workerPeer = (): Extract<Peer, { kind: "worker" }> => ({
  kind: "worker",
  socket: text(process.env.DOKANA_SOCKET, "DOKANA_SOCKET"), token: text(process.env.DOKANA_TOKEN, "DOKANA_TOKEN"),
  worker_id: text(process.env.DOKANA_WORKER_ID, "DOKANA_WORKER_ID"), generation: text(process.env.DOKANA_GENERATION, "DOKANA_GENERATION"),
});

/** Report hook invocations, not task state. No queue inspection, retries or continuation. */
export function registerWorkerLifecycle(pi: ExtensionAPI) {
  if (process.env.DOKANA_INPUT_BOUNDARIES !== "1") return;
  const peer = engineClient(workerPeer);
  let sequence = 0;
  let activation: number | undefined;
  pi.on("agent_start", async () => {
    activation = undefined;
    const issued = object(await peer.call("input_open", { version: 1, sequence: ++sequence }))?.activation;
    if (typeof issued !== "number" || !Number.isSafeInteger(issued) || issued <= 0) throw new Error("Invalid activation ACK");
    activation = issued;
  });
  pi.on("agent_before_settle", async () => {
    if (activation === undefined) throw new Error("Missing activation ACK");
    await peer.call("input_fence", { version: 1, sequence: ++sequence, activation });
  });
  pi.on("session_shutdown", () => peer.close());
}
