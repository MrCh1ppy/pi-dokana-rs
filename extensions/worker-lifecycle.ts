import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { engineClient, object, text, type Peer } from "./shared.ts";

export const workerPeer = (): Extract<Peer, { kind: "worker" }> => ({
  kind: "worker",
  socket: text(process.env.DOKANA_SOCKET, "DOKANA_SOCKET"), token: text(process.env.DOKANA_TOKEN, "DOKANA_TOKEN"),
  worker_id: text(process.env.DOKANA_WORKER_ID, "DOKANA_WORKER_ID"), generation: text(process.env.DOKANA_GENERATION, "DOKANA_GENERATION"),
});

/** Report hook invocations, not task state. No queue inspection, retries or continuation. */
export function registerWorkerLifecycle(pi: ExtensionAPI, peer = engineClient(workerPeer)) {
  let owner: Awaited<ReturnType<typeof peer.bind>> | undefined;
  const activeClient = () => {
    if (!owner?.current()) throw new Error("Dokana: no active worker transport");
    return owner;
  };
  if (process.env.DOKANA_INPUT_BOUNDARIES !== "1") return activeClient;
  let sequence = 0;
  let activation: number | undefined;
  pi.on("agent_start", async () => {
    activation = undefined;
    owner = undefined;
    const socket = await peer.bind();
    const issued = object(await socket.call("input_open", { version: 1, sequence: ++sequence }))?.activation;
    if (typeof issued !== "number" || !Number.isSafeInteger(issued) || issued <= 0) throw new Error("Invalid activation ACK");
    activation = issued;
    owner = socket;
  });
  pi.on("agent_before_settle", async () => {
    if (activation === undefined) throw new Error("Missing activation ACK");
    const socket = activeClient();
    owner = undefined;
    await socket.call("input_fence", { version: 1, sequence: ++sequence, activation });
  });
  return activeClient;
}
