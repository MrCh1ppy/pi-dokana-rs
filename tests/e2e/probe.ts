// Test only: exercise Pi's tool round trip and expose same-session tree navigation in RPC mode.
export default function (pi) {
  pi.registerTool({
    name: "e2e_echo",
    label: "E2E echo",
    description: "Echo a loopback test value",
    parameters: { type: "object", properties: { value: { type: "string" } }, required: ["value"] },
    async execute(_id, { value }) {
      return { content: [{ type: "text", text: value }] };
    },
  });

  pi.registerCommand("e2e-navigate", {
    description: "Navigate inside this test session without summarizing",
    async handler(id, ctx) {
      await ctx.waitForIdle();
      const { cancelled } = await ctx.navigateTree(id.trim(), { summarize: false });
      if (cancelled || ctx.sessionManager.getLeafId() !== id.trim()) {
        throw new Error(`Could not navigate to ${id}`);
      }
    },
  });
}
