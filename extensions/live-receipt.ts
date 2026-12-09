// Wire projection for the two live-message methods only. Never copy arbitrary
// error objects, request parameters, or unvalidated native output into Pi history.
export type LiveMethod = 'steer' | 'follow_up';
export const isLive = (method: string): method is LiveMethod => method === 'steer' || method === 'follow_up';
type Status = 'not_sent' | 'refused' | 'unknown';
export type FailureDetails = { delivery_status: Status; task_id?: string; rpc_id?: string };
const taskId = (v: unknown): v is string => typeof v === 'string' && /^[a-zA-Z0-9_-]{1,128}$/.test(v);
const nativeId = (v: unknown): v is string => typeof v === 'string' && /^dokana-input-[0-9]{1,20}$/.test(v);
const record = (v: unknown) => v && typeof v === 'object' && !Array.isArray(v) ? v as Record<string, unknown> : undefined;

export function failureData(v: unknown): FailureDetails | undefined {
  const d = record(v), status = d?.delivery_status;
  if (!d || (status !== 'not_sent' && status !== 'refused' && status !== 'unknown')) return;
  if (d.task_id !== undefined && !taskId(d.task_id)) return;
  if ((status === 'refused' || d.rpc_id !== undefined) && !nativeId(d.rpc_id)) return;
  return { delivery_status: status, ...(taskId(d.task_id) && {task_id:d.task_id}), ...(nativeId(d.rpc_id) && {rpc_id:d.rpc_id}) };
}
const unknownMessage = 'delivery status unknown; do not retry; check task result or status first';
export class DeliveryError extends Error {
  readonly details: FailureDetails;
  constructor(details: FailureDetails, message: string) { super(`Dokana: ${message}`); this.details = details; }
}
export function interrupted(task: unknown, possiblyWritten: boolean) {
  return new DeliveryError({ delivery_status: possiblyWritten ? 'unknown' : 'not_sent', ...(taskId(task) && {task_id:task}) },
    possiblyWritten ? unknownMessage : 'message not sent');
}
// Preserve useful human explanations from our authenticated engine, but never
// render an arbitrary remote string. Classification comes only from typed data.
const publicAdmission = new Set(['task is not on this branch', 'target task not found', 'message required', 'task_id required',
  'target belongs to another owner', 'worker inbox closed or full', 'too many outstanding worker inputs',
  'worker is not accepting messages (starting, settling or exited)', 'stale target generation', 'stale worker generation',
  'worker closed or timed out before write', 'method not authorized for this connection or generation',
  ...['queued','waiting','completed','completed_with_unawaited','needs_review'].map(s => `target task is ${s}, not running`)]);
export function remoteFailure(method: LiveMethod, task: unknown, data: FailureDetails | undefined, message: string) {
  if (!data || data.task_id !== (taskId(task) ? task : undefined)) return interrupted(task, true);
  let display = unknownMessage;
  if (data.delivery_status === 'refused') {
    display = `Pi rejected ${method}: ` + (message === `Pi rejected ${method}: extension commands cannot be queued` ? 'extension commands cannot be queued' : 'input refused');
  } else if (data.delivery_status === 'not_sent') {
    const prefix = 'message not sent: ';
    display = message.startsWith(prefix) && publicAdmission.has(message.slice(prefix.length)) ? message : 'message not sent';
  }
  return new DeliveryError(data, display);
}
export function successReceipt(task: unknown, value: unknown) {
  const r = record(value);
  if (!r || r.task_id !== task || !taskId(r.task_id) || !nativeId(r.rpc_id) || (r.disposition !== 'queued' && r.disposition !== 'handled')) throw interrupted(task, true);
  return { task_id:r.task_id, rpc_id:r.rpc_id, disposition:r.disposition };
}
