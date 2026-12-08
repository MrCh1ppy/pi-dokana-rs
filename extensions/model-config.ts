import { readFileSync } from "node:fs";
import { isAbsolute, join } from "node:path";
import type { ModelThinkingLevel } from "@earendil-works/pi-ai";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { parse, TomlError, type TomlTable, type TomlValue } from "smol-toml";
import type { Role } from "./shared.ts";

const THINKING = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] as const satisfies readonly ModelThinkingLevel[];
const table = (value: TomlValue | undefined): TomlTable | undefined =>
  value && typeof value === "object" &&
    [Object.prototype, null].includes(Object.getPrototypeOf(value)) ? value as TomlTable : undefined;

export function parseModelSpec(source: string, identity: Role) {
  let config: TomlTable;
  try {
    config = parse(source, { integersAsBigInt: "asNeeded", unsafeKeyBehaviour: "throw" });
  } catch (error) {
    // TomlError.message includes a source excerpt; don't send it back as a tool error.
    if (error instanceof TomlError) throw new Error(`invalid TOML at line ${error.line}, column ${error.column}`);
    throw error;
  }
  const key = `[agents.${identity}]`;
  const agent = table(table(config.agents)?.[identity]);
  if (!agent) throw new Error(`missing or invalid ${key}`);
  const model = agent.model;
  if (typeof model !== "string" || !/^[^/-][^/]*\/.+$/u.test(model) || /[\p{White_Space}\p{Cc}\uFEFF]/u.test(model)) {
    throw new Error(`${key}.model must be a provider/model ID`);
  }
  const thinking = THINKING.find((level) => level === agent.thinking);
  if (!thinking) throw new Error(`${key}.thinking must be one of ${THINKING.join(", ")}`);
  return { identity, model, thinking };
}

export async function resolveModel(ctx: ExtensionContext, identity: Role) {
  const home = process.env.HOME;
  if (!home || !isAbsolute(home)) throw new Error("Dokana: HOME must be absolute to locate ~/.pi/agent/pi-dokana.toml");
  const path = join(home, ".pi/agent/pi-dokana.toml");
  let spec: ReturnType<typeof parseModelSpec>;
  try {
    const source = new TextDecoder("utf-8", { fatal: true }).decode(readFileSync(path));
    spec = parseModelSpec(source, identity);
  } catch (error) {
    throw new Error(`Dokana: ${path}: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
  const slash = spec.model.indexOf("/"), provider = spec.model.slice(0, slash), id = spec.model.slice(slash + 1);
  const model = ctx.modelRegistry.find(provider, id);
  if (!model || model.provider !== provider || model.id !== id) {
    throw new Error(`Dokana: ${identity} model ${spec.model} was not found in Pi`);
  }
  const { getSupportedThinkingLevels } = await import("@earendil-works/pi-ai");
  const supported = getSupportedThinkingLevels(model);
  if (!supported.includes(spec.thinking)) {
    throw new Error(`Dokana: ${identity} model ${spec.model} does not support thinking=${spec.thinking} (supported: ${supported.join(", ")})`);
  }
  return { spec, model };
}

export async function applyJesterModel(pi: ExtensionAPI, ctx: ExtensionContext) {
  const { spec, model } = await resolveModel(ctx, "jester");
  if (!await pi.setModel(model)) throw new Error(`Dokana: no Pi authentication for Jester model ${spec.model}`);
  pi.setThinkingLevel(spec.thinking);
  const actual = pi.getThinkingLevel();
  if (actual !== spec.thinking) throw new Error(`Dokana: Pi selected thinking=${actual} for Jester; expected ${spec.thinking}`);
}
