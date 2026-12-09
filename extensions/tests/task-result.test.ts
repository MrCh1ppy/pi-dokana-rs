import assert from 'node:assert/strict';
import test from 'node:test';
import { presentResult, resultText } from '../task-result.ts';

test('single and unknown historical results keep their legacy bodies', () => {
  assert.equal(resultText('completed', ' answer\n'), ' answer\n');
  const old = { code: 1, prior_responses: 42 };
  assert.equal(presentResult('needs_review', old), old);
  assert.equal(resultText('needs_review', old), JSON.stringify(old));
});
test('stages are rendered once in occurrence order without mutating the receipt', () => {
  const multi = {final: 'B', prior_responses: ['A', 'A']};
  assert.equal(resultText('completed', multi), 'A\n\nA\n\nB');
  assert.equal(resultText('completed_with_unawaited', {assistant_result: multi, unawaited: ['child']}),
    'A\n\nA\n\nB\n\nUnawaited: ["child"]');
  assert.deepEqual(multi, {final: 'B', prior_responses: ['A', 'A']});
});
test('partial answers stay labelled and the original diagnostic remains visible', () => {
  const failure = {reason: 'missing fence', partial_responses: ['A', 'B']};
  assert.equal(resultText('needs_review', failure), 'Partial responses:\nA\n\nB\n\nDiagnostic: {"reason":"missing fence"}');
  assert.deepEqual(failure.partial_responses, ['A','B']);
});
