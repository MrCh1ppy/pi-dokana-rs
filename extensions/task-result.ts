// Format only known terminal shapes. The event itself stays unchanged for history and ACKs.
const strings = (value: unknown): value is string[] => Array.isArray(value) && value.every(s => typeof s === "string");

export function presentResult(status: string, value: unknown): unknown {
  if (!value || typeof value !== "object" || Array.isArray(value)) return value;
  const record = value as Record<string, unknown>;
  if (status === "completed_with_unawaited" && "assistant_result" in record && Array.isArray(record.unawaited)) {
    return `${resultText("completed", record.assistant_result)}\n\nUnawaited: ${JSON.stringify(record.unawaited)}`;
  }
  if (status === "completed" && strings(record.prior_responses) && typeof record.final === "string") {
    return [...record.prior_responses, record.final].join("\n\n");
  }
  if (status === "needs_review" && strings(record.partial_responses)) {
    const { partial_responses, ...diagnostic } = record;
    return `Partial responses:\n${partial_responses.join("\n\n")}\n\nDiagnostic: ${JSON.stringify(diagnostic)}`;
  }
  return value;
}

export function resultText(status: string, value: unknown): string {
  const body = presentResult(status, value);
  return typeof body === "string" ? body : JSON.stringify(body);
}
