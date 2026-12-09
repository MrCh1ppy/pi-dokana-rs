import { constants } from "node:fs";
import { open, opendir } from "node:fs/promises";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";
import { result } from "./shared.ts";

const MAX_RESULTS = 100, MAX_BYTES = 16 * 1024, MAX_DEPTH = 64, MAX_SCANNED = 50_000;
const DIRECTORY = constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW;
// Linux O_PATH is not exposed by node:fs. It pins the final inode without
// opening a FIFO/device for I/O and, with O_NOFOLLOW, pins a symlink itself.
const PATH_ONLY = 0o10000000 | constants.O_NOFOLLOW;
const fdPath = (fd: number) => `/proc/self/fd/${fd}`;

type ListingKind = "file" | "dir" | "link" | "other";
const encodedSize = (entry: unknown) => Buffer.byteLength(JSON.stringify(entry)) + 1;

function bounded<T>(measure: (entry: T) => number = encodedSize, maxBytes = MAX_BYTES) {
  const entries: T[] = [];
  const limits = new Set<string>();
  let bytes = 0;
  return { entries, limits, add(entry: T) {
    const size = measure(entry);
    if (entries.length >= MAX_RESULTS || bytes + size > maxBytes) {
      limits.add("output limit");
      return false;
    }
    entries.push(entry);
    bytes += size;
    return true;
  }, metadata: () => ({ truncated: limits.size > 0, limits: [...limits] }) };
}

// Open only one component at a time beneath a pinned directory. O_NOFOLLOW
// also rejects a directory replaced by a symlink between readdir and open.
async function withDirectory<T>(path: string, label: string, use: (fd: number) => Promise<T>): Promise<T> {
  const directory = await open(path, DIRECTORY).catch((error) => {
    throw new Error(`Dokana: cannot open ${JSON.stringify(label)} as a workspace directory (symlinks are not followed; ${error.code ?? "I/O error"})`);
  });
  try { return await use(directory.fd); } finally { await directory.close(); }
}

async function workspace<T>(cwd: string, use: (fd: number) => Promise<T>): Promise<T> {
  if (process.platform !== "linux") throw new Error("Dokana: workspace tools require Linux with /proc/self/fd");
  return withDirectory(cwd, ".", use);
}

async function* directoryEntries(fd: number, signal: AbortSignal | undefined) {
  signal?.throwIfAborted();
  const directory = await opendir(fdPath(fd), { encoding: "buffer" });
  for await (const entry of directory) {
    signal?.throwIfAborted();
    // Do not turn an undecodable byte name into a different, valid UTF-8 path.
    const raw = Buffer.from(entry.name);
    const name = raw.toString("utf8");
    yield { entry, name: Buffer.from(name).equals(raw) ? name : undefined };
  }
}

function workspacePath(path: string, tool: "ls" | "read", file = tool !== "ls") {
  const components = typeof path === "string" ? path.split("/") : [];
  if (typeof path !== "string" || !path || path.length > 4096 || /[\\\0]/.test(path) ||
      path.startsWith("/") || /^[a-z]:/i.test(path) || components.includes("..") ||
      (file && (!components.at(-1) || components.at(-1) === "." || Buffer.from(path).toString("utf8") !== path))) {
    throw new Error(`Dokana: ${tool} requires a workspace-relative ${file ? "file" : "directory"} path without '..'`);
  }
  const parts = components.filter((part) => part && part !== ".");
  if (parts.length - (file ? 1 : 0) > MAX_DEPTH) throw new Error(`Dokana: ${tool} path exceeds ${MAX_DEPTH} directory levels`);
  return parts;
}

async function readText(path: string, relative: string, signal?: AbortSignal) {
  signal?.throwIfAborted();
  const openFile = (name: string, flags: number) => open(name, flags).catch((error) => {
    throw new Error(`Dokana: cannot open workspace file ${JSON.stringify(relative)} (${error.code ?? "I/O error"})`);
  });
  const target = await openFile(path, PATH_ONLY);
  try {
    if (!(await target.stat()).isFile()) {
      throw new Error(`Dokana: ${JSON.stringify(relative)} is not a regular workspace file (symlinks are not followed)`);
    }
    signal?.throwIfAborted();
    // Reopen the validated inode, not the caller's path, which may now name something else.
    const file = await openFile(fdPath(target.fd), constants.O_RDONLY);
    try {
      const buffer = Buffer.alloc(MAX_BYTES + 1);
      let size = 0;
      while (size < buffer.length) {
        signal?.throwIfAborted();
        const { bytesRead } = await file.read(buffer, size, buffer.length - size, size);
        signal?.throwIfAborted();
        if (bytesRead === 0) break;
        size += bytesRead;
      }
      const truncated = size > MAX_BYTES;
      const prefix = buffer.subarray(0, Math.min(size, MAX_BYTES));
      const notText = () => new Error(`Dokana: ${JSON.stringify(relative)} is not UTF-8 text without NUL bytes`);
      if (prefix.includes(0)) throw notText();
      let text: string;
      try {
        // If the byte limit cuts a UTF-8 code point, omit that incomplete character.
        text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(prefix, { stream: truncated });
      } catch { throw notText(); }
      return { path: relative, text, truncated };
    } finally { await file.close(); }
  } finally { await target.close(); }
}

function exactName(name: string) {
  if (typeof name !== "string" || !name || name === "." || name === ".." || /^[a-z]:/i.test(name) ||
      /[/\\\0*?\[\]{}]/.test(name) || Buffer.byteLength(name) > 255) {
    throw new Error("Dokana: find_exact requires one complete filename (basename), without a path or wildcards");
  }
  return name;
}

export function registerWorkspaceTools(pi: ExtensionAPI) {
  pi.registerTool({
    name: "ls", label: "List workspace directory",
    description: "List one directory (default: workspace root). Returns workspace-relative paths grouped as file and dir, with link and other when present. Does not follow symlinks; reports truncation.",
    parameters: Type.Object({ path: Type.Optional(Type.String({ minLength: 1, maxLength: 4096 })) }, { additionalProperties: false }),
    async execute(_id, { path = "." }, signal, _update, ctx) {
      const parts = workspacePath(path, "ls");
      const prefix = parts.length ? `${parts.join("/")}/` : "";
      const output = bounded<[ListingKind, string]>(([, relative]) => encodedSize(relative));
      const list = async (fd: number, index: number): Promise<void> => {
        signal?.throwIfAborted();
        if (index < parts.length) {
          return withDirectory(`${fdPath(fd)}/${parts[index]}`, parts.slice(0, index + 1).join("/"), (child) => list(child, index + 1));
        }
        let scanned = 0;
        for await (const { entry, name } of directoryEntries(fd, signal)) {
          if (++scanned > MAX_SCANNED) { output.limits.add("scan limit"); break; }
          if (name === undefined) { output.limits.add("non-UTF-8 names omitted"); continue; }
          const kind = entry.isDirectory() ? "dir" : entry.isFile() ? "file" : entry.isSymbolicLink() ? "link" : "other";
          if (!output.add([kind, prefix + name])) break;
        }
      };
      await workspace(ctx.cwd, (fd) => list(fd, 0));
      const grouped: { file: string[]; dir: string[]; link?: string[]; other?: string[] } = { file: [], dir: [] };
      for (const [kind, relative] of output.entries) (grouped[kind] ??= []).push(relative);
      const { truncated, limits } = output.metadata();
      return result({ ...grouped, truncated, ...(truncated ? { limits } : {}) });
    },
  });

  pi.registerTool({
    name: "find_exact", label: "Find exact workspace filename",
    description: "Find regular files anywhere in the workspace by exact case-sensitive basename. No paths or wildcards. Returns workspace-relative paths for all matches up to reported limits; does not follow symlinks.",
    parameters: Type.Object({ name: Type.String({ minLength: 1, maxLength: 255 }) }, { additionalProperties: false }),
    async execute(_id, { name }, signal, _update, ctx) {
      exactName(name);
      const output = bounded<string>();
      let scanned = 0;
      const scan = async (fd: number, parent: string, depth: number): Promise<boolean> => {
        for await (const { entry, name: child } of directoryEntries(fd, signal)) {
          if (++scanned > MAX_SCANNED) { output.limits.add("scan limit"); return false; }
          if (child === undefined) {
            if (entry.isDirectory()) output.limits.add("non-UTF-8 directories omitted");
            continue;
          }
          const relative = parent ? `${parent}/${child}` : child;
          if (entry.isDirectory()) {
            if (depth >= MAX_DEPTH) output.limits.add("depth limit");
            else if (!await withDirectory(`${fdPath(fd)}/${child}`, relative, (next) => scan(next, relative, depth + 1))) return false;
          } else if (entry.isFile() && child === name && !output.add(relative)) return false;
        }
        return true;
      };
      await workspace(ctx.cwd, (fd) => scan(fd, "", 0));
      const metadata = output.metadata();
      if (!output.entries.length) {
        if (metadata.truncated) throw new Error(`Dokana: no match found for ${JSON.stringify(name)} in partial search (${metadata.limits.join(", ")})`);
        throw new Error(`Dokana: no file with exact basename ${JSON.stringify(name)} in the workspace`);
      }
      return result({ paths: output.entries.sort(), ...metadata });
    },
  });

  pi.registerTool({
    name: "read", label: "Read workspace file",
    description: "Read the first 16 KiB of one UTF-8 text file by workspace-relative path. Only regular files; symlinks are not followed. Returns path, text, and whether it was truncated.",
    parameters: Type.Object({ path: Type.String({ minLength: 1, maxLength: 4096 }) }, { additionalProperties: false }),
    async execute(_id, { path }, signal, _update, ctx) {
      const parts = workspacePath(path, "read");
      const relative = parts.join("/");
      const descend = (fd: number, index: number): ReturnType<typeof readText> => {
        signal?.throwIfAborted();
        const child = `${fdPath(fd)}/${parts[index]}`;
        if (index === parts.length - 1) return readText(child, relative, signal);
        return withDirectory(child, parts.slice(0, index + 1).join("/"), (next) => descend(next, index + 1));
      };
      return result(await workspace(ctx.cwd, (fd) => descend(fd, 0)));
    },
  });
}
