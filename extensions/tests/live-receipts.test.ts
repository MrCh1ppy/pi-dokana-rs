import assert from 'node:assert/strict';
import { test } from 'node:test';
import { registerHooks } from 'node:module';
import { createServer, type Socket } from 'node:net';
import { createInterface } from 'node:readline';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

// Pi supplies TypeBox during extension loading. Here only registration schemas
// are stubbed: both execute functions, discovery handshake, socket and JSONL are real.
const hook = registerHooks({resolve(id, ctx, next) {
  if (id === 'typebox') return {shortCircuit:true, url:'data:text/javascript,export const Type=new Proxy({}, {get:()=>()=>({})})'};
  return next(id, ctx);
}});
const { registerFrontendTasks } = await import('../frontend-tasks.ts');
const { engineClient } = await import('../shared.ts');
hook.deregister();

const task = 'live-task', token = 'secret-credential-canary', prompt = 'secret-prompt-canary', message = 'secret-message-canary';
const methods = ['steer','follow_up'] as const;
type Frame = {id:number; method:string; params:Record<string,unknown>};
const reply = (s:Socket, id:number, body:object) => s.write(JSON.stringify({jsonrpc:'2.0',id,...body})+'\n');
const fail = (s:Socket, id:number, data?:unknown, reason=prompt) => reply(s,id,{error:{code:-32000,message:reason,data}});
const ok = (s:Socket, id:number, rpc_id:string, disposition:string) => reply(s,id,{result:{task_id:task,rpc_id,disposition}});
function checkFailure(r, delivery_status, rpc_id?:string) {
  assert.equal(r.isError,true);
  assert.deepEqual(r.details,{delivery_status,task_id:task,...(rpc_id && {rpc_id})});
  for (const secret of [prompt, token, message]) assert.ok(!JSON.stringify(r).includes(secret));
  if (delivery_status === 'unknown') assert.match(r.content[0].text,/do not retry; check task result or status first/);
}
async function fixture(handler:(s:Socket,f:Frame)=>void, exercise:Function, opts:{missing?:boolean; badHello?:boolean; timeout?:number}={}) {
  const dir = await mkdtemp(join(tmpdir(),'dkr-')), path = join(dir,'sock'), history = join(dir,'history');
  const frames:Frame[] = [], sockets = new Set<Socket>();
  const server = createServer(s => {
    sockets.add(s); s.on('close',()=>sockets.delete(s)); s.on('error',()=>{});
    createInterface({input:s}).on('line',line=> {
      const f = JSON.parse(line);
      if (f.method === 'hello') {
        if (opts.badHello) fail(s,f.id,{delivery_status:'unknown'},token);
        else reply(s,f.id,{result:{ok:true}});
      } else { frames.push(f); handler(s,f); }
    });
  });
  await new Promise<void>(resolve=>server.listen(path,resolve));
  await writeFile(history,'');
  const tools = new Map(), pi = {on(){}, registerTool(tool){tools.set(tool.name,tool);}};
  const ctx = {isIdle:()=>false,sessionManager:{getSessionFile:()=>history,getSessionId:()=> 'session',getBranch:()=>[]}};
  const client = engineClient(()=>({kind:'frontend',socket:opts.missing ? path+'-missing' : path,token}),opts.timeout);
  const front = registerFrontendTasks(pi,{specialistMessages:true,createClient:()=>client});
  front.start(ctx);
  const run = (name, input={task_id:task,message})=>tools.get(name).execute('frontend-tool-id',input,undefined,undefined,ctx);
  try { await exercise(run,frames); }
  finally { front.close(); for (const s of sockets) s.destroy(); await new Promise(r=>server.close(r)); await rm(dir,{recursive:true}); }
}
for (const method of methods) {
  test(`${method}: typed refusals, safe admission errors, malformed peer, no replay`, async()=> {
    const native = 'dokana-input-123'; let n=0;
    await fixture((s,f)=>{
      const data = {task_id:task,rpc_id:native,debug:{token,message,prompt}};
      switch (++n) {
        case 1: return fail(s,f.id,{...data,delivery_status:'refused'},`Pi rejected ${method}: extension commands cannot be queued`);
        case 2: return fail(s,f.id,{...data,delivery_status:'not_sent'},message);
        case 3: return fail(s,f.id,{...data,delivery_status:'unknown'},token);
        case 4: return fail(s,f.id,undefined,'message not sent');
        case 5: return fail(s,f.id,{...data,delivery_status:'refused',rpc_id:String(f.id)});
        case 6: return fail(s,f.id,{...data,delivery_status:'not_sent',task_id:'other'});
        case 7: return reply(s,f.id,{result:{...data,disposition:'bogus'}});
        case 8: return s.destroy();
      }
    }, async(run,frames)=>{
      checkFailure(await run(method,{task_id:task,message:' '}),'not_sent');
      const rejected = await run(method); checkFailure(rejected,'refused',native);
      assert.match(rejected.content[0].text,/extension commands cannot be queued/);
      checkFailure(await run(method),'not_sent',native);
      checkFailure(await run(method),'unknown',native);
      for(let i=0;i<5;i++) checkFailure(await run(method),'unknown');
      assert.deepEqual(frames.map(f=>f.method),Array(8).fill(method));
    });
  });
}
test('no connection or rejected hello is definitely before the user frame', async()=>{
  for (const opts of [{missing:true},{badHello:true}]) await fixture(()=>assert.fail(),async(run,frames)=>{
    for(const method of methods) checkFailure(await run(method),'not_sent');
    assert.equal(frames.length,0);
  },opts);
});
test('timeout, late response and reversed concurrent receipts never cross calls or replay',async()=>{
  let n=0, lateId=0, first:Frame, expired:Socket;
  await fixture((s,f)=>{
    switch (++n) {
      case 1: expired=s; return; // actual frontend timer, socket left open
      case 2: assert.notEqual(s,expired); lateId=f.id; return fail(s,f.id,{delivery_status:'unknown',task_id:task,rpc_id:'dokana-input-1'});
      case 3: first=f; return;
      case 4: ok(s,lateId,'dokana-input-1','queued'); ok(s,f.id,'dokana-input-3','handled'); ok(s,first.id,'dokana-input-2','queued'); return;
    }
  },async(run,frames)=>{
    checkFailure(await run('steer'),'unknown');
    checkFailure(await run('follow_up'),'unknown','dokana-input-1');
    const pair=await Promise.all(methods.map(m=>run(m)));
    for(const [i,r] of pair.entries()) {
      assert.ok(!r.isError);
      assert.deepEqual(r.details,{task_id:task,rpc_id:`dokana-input-${i+2}`,disposition:i?'handled':'queued'});
      assert.deepEqual(JSON.parse(r.content[0].text),r.details);
    }
    assert.deepEqual(frames.map(f=>f.method),['steer','follow_up','steer','follow_up']);
  },{timeout:300});
});
