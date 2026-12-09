import { createBashToolDefinition, type ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { registerFrontendTasks } from "./frontend-tasks.ts";
import { lockRole } from "./shared.ts";
import { registerWorkspaceTools } from "./workspace-tools.ts";

export default function (pi: ExtensionAPI) {
  registerWorkspaceTools(pi);
  // Pi starts with --no-builtin-tools, so register the native shell tool explicitly.
  pi.registerTool(createBashToolDefinition(process.cwd()));
  lockRole(pi, ["delegate", "task_status", "cancel", "steer", "follow_up", "ls", "find_exact", "read", "bash"], "alfred", async (ctx) => {
    tasks.close();
    try {
      // Load inside session_start so missing/broken model code cannot disable the extension itself.
      const { applyAlfredModel } = await import("./model-config.ts");
      await applyAlfredModel(pi, ctx);
    } catch (error) {
      throw new Error(`Dokana: could not configure Alfred model: ${String(error)}`, { cause: error });
    }
    tasks.start(ctx);
  });
  const tasks = registerFrontendTasks(pi, { specialistMessages: true });
}
