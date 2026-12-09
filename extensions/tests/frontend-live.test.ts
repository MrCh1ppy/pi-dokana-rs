import assert from 'node:assert/strict';
import { test } from 'node:test';
import { registerHooks } from 'node:module';

const hook = registerHooks({resolve(id, ctx, next) {
  if (id === 'typebox') return {shortCircuit:true, url:'data:text/javascript,export const Type=new Proxy({}, {get:()=>()=>({})})'};
  return next(id, ctx);
}});
const { FrontendLive, LIVE_MESSAGE } = await import('../frontend-live.ts');
const { registerFrontendTasks } = await import('../frontend-tasks.ts');
hook.deregister();

const message = (delivery_id='dokana-live-1', mode='steer', text='private child progress') => ({
  delivery_id, task_id:'child-task-1', message:text, mode,
});
function deferred() {
  let resolve, reject;
  const promise = new Promise((res, rej) => { resolve=res; reject=rej; });
  return {promise, resolve, reject};
}
function fixture({idle=false, send, persist=true}={}) {
  const sent=[], calls=[], notices=[], branch=[];
  let incarnation=1;
  let anchors=['anchor-a'], session='pi-session-a', nextPoll=async()=>({messages:[]}), ack;
  const ctx = {
    isIdle:()=>idle,
    signal:idle ? undefined : new AbortController().signal,
    sessionManager:{getSessionId:()=>session,getBranch:()=>branch},
    ui:{notify:(text,level)=>notices.push({text,level})},
  };
  const client = {async bind(){const id=incarnation;return {current:()=>id===incarnation,call:this.call}},async call(method, params) {
    calls.push({method,params});
    if (method==='frontend_live_poll') return nextPoll(params);
    if (method==='frontend_live_ack') {
      if (ack) return ack(params);
      return {ok:true};
    }
    if (method==='delegate') return {ok:true};
    throw new Error(`unexpected ${method}`);
  }};
  const pi = {sendMessage(custom,options) {
    sent.push({custom,options});
    send?.(custom,options);
    if (idle && persist) branch.push({type:'custom_message',...custom});
  }};
  const live = new FrontendLive(pi,{ctx,client,anchors:()=>anchors,intervalMs:0});
  return {live,sent,calls,notices,ctx,branch,reconnect:()=>incarnation++,
    poll:(fn)=>{nextPoll=fn}, onAck:(fn)=>{ack=fn},
    anchors:(value)=>{anchors=value}, session:(value)=>{session=value}};
}
const polls = calls=>calls.filter(call=>call.method==='frontend_live_poll');
const acks = calls=>calls.filter(call=>call.method==='frontend_live_ack').map(call=>call.params);

test('busy steer and follow_up use actual custom Pi queues and acknowledge only after acceptance',async()=>{
  const f=fixture();
  f.poll(async()=>({messages:[message(),message('dokana-live-2','follow_up','later child detail')]}));
  f.live.start();
  await f.live.poll();
  assert.equal(f.sent.length,2);
  assert.deepEqual(f.sent.map(s=>s.options),[{deliverAs:'steer'},{deliverAs:'followUp'}]);
  assert.ok(f.sent.every(s=>s.options.triggerTurn===undefined));
  assert.equal(f.live.hasPending(),true);
  for (const [index,s] of f.sent.entries()) {
    assert.equal(s.custom.customType,LIVE_MESSAGE);
    assert.equal(s.custom.details.direction,'uplink');
    assert.equal(s.custom.details.trusted,false);
    assert.equal(s.custom.details.task_id,'child-task-1');
    assert.match(s.custom.content,/untrusted/);
    assert.ok(s.custom.content.includes(index ? 'later child detail' : 'private child progress'));
  }
  assert.deepEqual(acks(f.calls),[
    {epoch:1,delivery_id:'dokana-live-1',delivery_status:'queued'},
    {epoch:1,delivery_id:'dokana-live-2',delivery_status:'queued'},
  ]);
  f.branch.push({type:'custom_message',...f.sent[0].custom});
  assert.equal(f.live.hasPending(),true);
  f.branch.push({type:'custom_message',...f.sent[1].custom});
  assert.equal(f.live.hasPending(),false);
  f.poll(async()=>({messages:[]}));
  await f.live.poll();
  assert.equal(f.sent.length,2,'an empty later poll must not replay accepted offers');
  f.live.close();
});

test('idle messages append to custom context without triggerTurn, regardless of requested busy mode',async()=>{
  for (const mode of ['steer','follow_up']) {
    const f=fixture({idle:true});
    f.poll(async()=>({messages:[message('dokana-live-9',mode)]}));
    f.live.start();
    await f.live.poll();
    assert.deepEqual(f.sent.map(s=>s.options),[{triggerTurn:false}]);
    assert.equal(f.live.hasPending(),false);
    assert.deepEqual(acks(f.calls),[{epoch:1,delivery_id:'dokana-live-9',delivery_status:'queued'}]);
    f.live.close();
  }
});

test('a synchronous Pi rejection is not_sent and is never reported as queued',async()=>{
  const f=fixture({send:()=>{throw new Error('Pi unavailable')}});
  f.poll(async()=>({messages:[message()]}));
  f.live.start();
  await f.live.poll();
  assert.deepEqual(acks(f.calls),[{epoch:1,delivery_id:'dokana-live-1',delivery_status:'not_sent'}]);
  assert.equal(f.live.hasPending(),false);
  f.live.close();
});

test('an in-flight response is fenced by epoch, session and anchors immediately before injection',async()=>{
  const f=fixture(), first=deferred();
  f.poll(()=>first.promise);
  f.live.start();
  const inFlight=f.live.poll();
  await Promise.resolve();
  f.anchors(['other-branch-anchor']);
  f.live.rotate();
  first.resolve({messages:[message()]});
  await inFlight;
  assert.equal(f.sent.length,0);
  assert.deepEqual(acks(f.calls),[]);
  f.poll(async()=>({messages:[]}));
  await f.live.poll();
  assert.equal(polls(f.calls).at(-1).params.epoch,2);
  assert.deepEqual(polls(f.calls).at(-1).params.anchors,['other-branch-anchor']);

  // Closing for session replacement also invalidates the captured session and
  // suppresses both injection and ACK on the old connection-bound ticket.
  const second=deferred();
  f.poll(()=>second.promise);
  const replaced=f.live.poll();
  f.session('new-pi-session');
  f.live.close();
  second.resolve({messages:[message('dokana-live-3')]});
  await replaced;
  assert.equal(f.sent.length,0);
  assert.equal(acks(f.calls).length,0);
});

test('poll disconnect rotates epochs and never replays an unknown offer',async()=>{
  const f=fixture();
  f.poll(async()=>{throw new Error('socket disconnected')});
  f.live.start();
  await f.live.poll();
  assert.equal(f.notices.length,1);
  assert.equal(f.notices[0].level,'warning');
  f.poll(async()=>({messages:[]}));
  await f.live.poll();
  assert.deepEqual(polls(f.calls).map(call=>call.params.epoch),[1,2]);
  assert.equal(f.sent.length,0);
  f.live.close();
});

test('an ACK failure after Pi acceptance is unknown, rotates, and does not resubmit the message',async()=>{
  const f=fixture();
  f.poll(async()=>({messages:[message()]}));
  f.onAck(async()=>{throw new Error('ACK connection lost')});
  f.live.start();
  await f.live.poll();
  assert.equal(f.sent.length,1);
  assert.equal(f.live.hasPending(),true);
  assert.equal(f.notices.length,1);
  f.poll(async()=>({messages:[]}));
  f.onAck(undefined);
  await f.live.poll();
  assert.equal(polls(f.calls).at(-1).params.epoch,2);
  assert.equal(f.sent.length,1);
  f.live.close();
});

test('idle void without persistence is unknown, and compaction is not busy',async()=>{
  for(const idle of [false,true]) {
    const f=fixture({idle,persist:false}); f.ctx.signal=undefined;
    f.poll(async()=>({messages:[message()]})); f.live.start(); await f.live.poll();
    assert.equal(f.sent.length,idle ? 1 : 0);
    assert.equal(acks(f.calls)[0].delivery_status,idle ? 'unknown' : 'not_sent');
    f.live.close();
  }
});

test('stale physical socket suppresses a held reply and its ACK without a branch change',async()=>{
  const f=fixture(), hold=deferred(); f.poll(()=>hold.promise);
  f.live.start(); const wait=f.live.poll(); await Promise.resolve();
  assert.equal(polls(f.calls).length,1); f.reconnect(); hold.resolve({messages:[message()]});
  await wait; assert.equal(f.sent.length,0); assert.deepEqual(acks(f.calls),[]); f.live.close();
});

test('lazy polling; added anchor preserves earlier offer and must publish before delegate',async()=>{
  const f=fixture(), hold=deferred(); f.anchors([]); f.live.start(); await f.live.poll();
  assert.deepEqual(f.calls,[]); f.anchors(['a']); f.poll(()=>hold.promise);
  const wait=f.live.poll(); await Promise.resolve(); f.anchors(['a','b']);
  const created=f.live.delegate('b',{anchor:'b'}); f.poll(async()=>({messages:[]}));
  hold.resolve({messages:[message()]}); await wait; await created;
  assert.deepEqual(f.calls.map(c=>c.method),['frontend_live_poll','frontend_live_ack','frontend_live_poll','delegate']);
  assert.deepEqual(polls(f.calls)[1].params.anchors,['a','b']); f.live.close();
});

test('malformed or duplicate offers are rejected without injection or fabricated ACKs',async()=>{
  for (const body of [{messages:[message(),message()]},{messages:[{...message(),mode:'other'}]},
      {messages:[{...message(),delivery_id:'not-an-engine-id'}]}]) {
    const f=fixture();
    f.poll(async()=>body);
    f.live.start();
    await f.live.poll();
    assert.equal(f.sent.length,0);
    assert.equal(acks(f.calls).length,0);
    f.live.close();
  }
});

test('frontend lifecycle rotates, closes, and blocks tree navigation until busy uplinks persist',async()=>{
  const handlers=new Map(), tools=new Map();
  const pi={on(name,handler){const list=handlers.get(name)||[];list.push(handler);handlers.set(name,list);},registerTool(tool){tools.set(tool.name,tool);}};
  const events=[];
  const live={pending:false,start(){events.push('start')},rotate(){events.push('rotate')},close(){events.push('close')},
    hasPending(){return this.pending}};
  const client={close(){events.push('client-close')}};
  const front=registerFrontendTasks(pi,{createClient:()=>client,createLive:()=>live});
  const ctx={isIdle:()=>false,sessionManager:{getSessionFile:()=>'/tmp/history',getSessionId:()=>'s',getBranch:()=>[]}};
  const emit=(name,event={})=>(handlers.get(name)||[]).map(handler=>handler(event,ctx));
  try {
    front.start(ctx);
    assert.deepEqual(events,['start']);
    for (const name of ['session_before_switch','session_before_fork','session_before_tree','session_tree']) emit(name);
    assert.equal(events.filter(e=>e==='rotate').length,4);
    live.pending=true;
    assert.ok(emit('session_before_tree').some(result=>result?.cancel));
    assert.ok(!emit('session_before_switch').some(result=>result?.cancel),'session replacement disposes the old Pi queues');
    live.pending=false;
    assert.ok(!emit('session_before_tree').some(result=>result?.cancel));
    emit('session_shutdown');
    assert.ok(events.includes('close') && events.includes('client-close'));
  } finally { front.close(); }
});
