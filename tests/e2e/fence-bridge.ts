// Test fixture only: delay real Pi input expansion. An ordered, rejected
// lifecycle request behind BeforeIdle witnesses that Rust processed the fence
// without requiring that the fence ACK (which Pi is awaiting) has returned.
import { createServer, createConnection } from 'node:net';
import { createInterface } from 'node:readline';
import { writeFileSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import bridge from '../../extensions/worker-bridge.ts';

export default async function(pi) {
  const backend = process.env.DOKANA_SOCKET, socket = join(process.cwd(), 'fence-test.sock');
  const proxy = createServer(front => {
    const back = createConnection(backend), fences = new Map();
    createInterface({input:front}).on('line', line => {
      const req = JSON.parse(line);
      if (req.method === 'input_fence') fences.set(req.id, req.params.activation);
      back.write(line+'\n');
      if (req.method === 'input_fence') back.write(JSON.stringify({jsonrpc:'2.0', id:-req.params.activation,
        method:'input_open', params:{version:1, sequence:0}})+'\n');
    });
    createInterface({input:back}).on('line', line => {
      const reply = JSON.parse(line);
      if (reply.id < 0) {
        if (!reply.error) throw new Error('stale Active accepted');
        writeFileSync(`sealed-${-reply.id}`, ''); return;
      }
      if (fences.has(reply.id) && reply.result?.ok) writeFileSync(`ack-${fences.get(reply.id)}`, '');
      front.write(line+'\n');
    });
    front.on('close',()=>back.destroy()); back.on('close',()=>front.destroy());
  });
  await new Promise<void>(resolve=>proxy.listen(socket,resolve));
  process.env.DOKANA_SOCKET=socket;
  pi.registerCommand('m1-fixture-command',{description:'Test-only non-queueable command',handler:async()=>{throw new Error('unexpected command execution');}});
  pi.on('input',async event=>{
    if(event.text==='handled once') return {action:'handled'};
    if(event.text==='delayed follow-up') { writeFileSync('input-started',''); await readFile('release-input'); }
  });
  bridge(pi);
  pi.on('session_shutdown',()=>{proxy.close();});
}
