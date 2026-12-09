// Test-only: a natural second answer need not correspond to a Dokana control.
import bridge from '../../extensions/worker-bridge.ts';
export default function (pi) {
  bridge(pi);
  pi.on('turn_end', event => {
    if (event.message.content.some(part => part.type === 'text' && part.text === 'child first answer')) {
      return {entries: [...event.entries, {type: 'custom_message', customType: 'test:phase',
        content: 'fixture second stage', display: false}], continue: true};
    }
  });
}
