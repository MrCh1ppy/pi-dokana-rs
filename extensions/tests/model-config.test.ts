import assert from "node:assert/strict";
import { test } from "node:test";
import { parseModelSpec } from "../model-config.ts";

test("resolve only the requested TOML role and preserve its full Pi model ID", () => {
  const source = String.raw`
    [agents]
    alfred = { model = 'provider/coordinator', thinking = 'off' }
    [agents."frontend-worker"]
    model = "provider/org/model\u002Dui:free" # trailing comment
    thinking = 'xhigh'
  `;
  assert.deepEqual(parseModelSpec(source, "frontend-worker"), {
    identity: "frontend-worker", model: "provider/org/model-ui:free", thinking: "xhigh",
  });
  assert.deepEqual(parseModelSpec(source, "alfred"), { identity: "alfred", model: "provider/coordinator", thinking: "off" });
  assert.throws(() => parseModelSpec(source, "explorer"), /missing or invalid \[agents\.explorer\]/);
  assert.throws(() => parseModelSpec("[agents.jester]\nmodel = 'p/legacy'\nthinking = 'off'", "alfred"),
    /missing or invalid \[agents\.alfred\]/);
});

test("reject invalid TOML, wrong value types, and invalid model and thinking values", () => {
  for (const fields of ["model =", "model = 'p/a'\nmodel = 'p/b'", "[[agents.alfred]]\nmodel = 'p/a'"]) {
    assert.throws(() => parseModelSpec(`[agents.alfred]\n${fields}`, "alfred"), /invalid TOML/);
  }
  for (const model of ["3", "'model'", "'/model'", "'p/'", "'-p/model'", "'p/model '", String.raw`"p/\u0085model"`]) {
    assert.throws(() => parseModelSpec(`[agents.alfred]\nmodel = ${model}\nthinking = 'off'`, "alfred"), /provider\/model ID/);
  }
  for (const thinking of ["", "\nthinking = 5", "\nthinking = 'MAX'"]) {
    assert.throws(() => parseModelSpec(`[agents.alfred]\nmodel = 'p/model'${thinking}`, "alfred"), /thinking must be one of/);
  }
});
