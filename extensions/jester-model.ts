import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { getSupportedThinkingLevels, type ModelThinkingLevel } from "@earendil-works/pi-ai";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";

const exec = promisify(execFile);

// The caller must await this and treat rejection as a failed Jester setup.
export async function applyJesterModel(pi: ExtensionAPI, ctx: ExtensionContext) {
  const { stdout } = await exec(process.env.DOKANA_ENGINE || "dokana-engine",
    ["model-config", "jester"], { cwd: ctx.cwd, timeout: 10_000 });
  const { model: reference, thinking } = JSON.parse(stdout) as { model: string; thinking: ModelThinkingLevel };
  const slash = reference.indexOf("/");
  const provider = reference.slice(0, slash), id = reference.slice(slash + 1);
  const model = ctx.modelRegistry.find(provider, id);
  if (!model || model.provider !== provider || model.id !== id) {
    throw new Error(`Dokana: Jester model ${reference} was not found in Pi`);
  }
  const supported = getSupportedThinkingLevels(model);
  if (!supported.includes(thinking)) {
    throw new Error(`Dokana: Jester model ${reference} does not support thinking=${thinking} (supported: ${supported.join(", ")})`);
  }
  if (!await pi.setModel(model)) throw new Error(`Dokana: no Pi authentication for Jester model ${reference}`);
  pi.setThinkingLevel(thinking);
  const actual = pi.getThinkingLevel();
  if (actual !== thinking) throw new Error(`Dokana: Pi selected thinking=${actual} for Jester; expected ${thinking}`);
}
