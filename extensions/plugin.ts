import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { registerFrontendTasks } from "./frontend-tasks.ts";

export default function (pi: ExtensionAPI) {
  const tasks = registerFrontendTasks(pi, { coordinatorTools: false });
  pi.on("session_start", (_event, ctx) => tasks.start(ctx));
}
