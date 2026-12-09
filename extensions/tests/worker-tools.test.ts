import assert from 'node:assert/strict';
import { test } from 'node:test';
import { registerHooks } from 'node:module';
import { createServer } from 'node:net';
import { createInterface } from 'node:readline';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

const nativeSource=`
const tool=name=>({name,label:name,parameters:{},execute:async()=>({content:[]})});
export const createReadToolDefinition=()=>tool('read');
export const createGrepToolDefinition=()=>tool('grep');
export const createFindToolDefinition=()=>tool('find');
export const createLsToolDefinition=()=>tool('ls');
export const createBashToolDefinition=()=>tool('bash');
export const createEditToolDefinition=()=>tool('edit');
export const createWriteToolDefinition=()=>tool('write');
`;
registerHooks({resolve(id,ctx,next) {
  if (id==='typebox') return {shortCircuit:true,url:'data:text/javascript,export const Type=new Proxy({}, {get:()=>()=>({})})'};
  if (id==='@earendil-works/pi-coding-agent') return {shortCircuit:true,
    url:`data:text/javascript,${encodeURIComponent(nativeSource)}`};
  if (id==='@earendil-works/pi-ai') return {shortCircuit:true,
    url:'data:text/javascript,export const getSupportedThinkingLevels=()=>["medium","high"]'};
  return next(id,ctx);
}});

const ENV=['DOKANA_SOCKET','DOKANA_TOKEN','DOKANA_WORKER_ID','DOKANA_GENERATION','DOKANA_IDENTITY','DOKANA_INPUT_BOUNDARIES'];
function environment(role,socket,task) {
  const previous=Object.fromEntries(ENV.map(key=>[key,process.env[key]]));
  Object.assign(process.env,{DOKANA_SOCKET:socket,DOKANA_TOKEN:'worker-token',DOKANA_WORKER_ID:task,
    DOKANA_GENERATION:'1',DOKANA_IDENTITY:role});
  process.env.DOKANA_INPUT_BOUNDARIES='1';
  return ()=>{for(const key of ENV){if(previous[key]===undefined)delete process.env[key];else process.env[key]=previous[key];}};
}
function extension() {
  const tools=new Map(), handlers=new Map(); let active=[];
  const pi={
    on(name,handler){const list=handlers.get(name)||[];list.push(handler);handlers.set(name,list);},
    registerTool(tool){tools.set(tool.name,tool);},
    setActiveTools(names){active=[...names];},getActiveTools(){return [...active];},
  };
  const fire=async(name,event,ctx)=>{const results=[];for(const handler of handlers.get(name)||[])results.push(await handler(event,ctx));return results;};
  return {pi,tools,fire,active:()=>active};
}
function context(callIds=[]) {
  const notices=[];
  const ctx={
    modelRegistry:{find(provider,id){return provider==='test'&&id==='explorer'?{provider,id}:undefined;}},
    sessionManager:{getSessionId:()=> 'managed-parent-pi',getBranch:()=>[
      {id:'assistant',type:'message',message:{role:'assistant',content:callIds.map(id=>({type:'toolCall',id,name:'delegate'}))}},
    ],getEntry:()=>undefined,getSessionFile:()=>'/tmp/managed-history'},
    ui:{notify:(text,level)=>notices.push({text,level})},shutdown(){},abort(){},
  };
  return {ctx,notices};
}
async function server(handler) {
  const dir=await mkdtemp(join(tmpdir(),'dkr-worker-')), socket=join(dir,'socket');
  const frames=[], owners=[], sockets=new Set(); let nextConnection=0;
  const instance=createServer(s=>{
    const connection=++nextConnection;
    sockets.add(s);s.on('close',()=>sockets.delete(s));s.on('error',()=>{});
    createInterface({input:s}).on('line',line=>{
      const frame=JSON.parse(line);
      if(frame.method==='hello') {
        s.write(JSON.stringify({jsonrpc:'2.0',id:frame.id,result:{ok:true}})+'\n');
      } else {frames.push(frame);owners.push(connection);handler(s,frame);}
    });
  });
  await new Promise(resolve=>instance.listen(socket,resolve));
  return {socket,frames,owners,dir,async close(){for(const s of sockets)s.destroy();await new Promise(r=>instance.close(r));await rm(dir,{recursive:true,force:true});}};
}
const reply=(socket,id,result)=>socket.write(JSON.stringify({jsonrpc:'2.0',id,result})+'\n');

test('read-only and writable leaves expose only native role tools plus send and trusted own-task context',async()=>{
  for(const [role,expected] of [['explorer',['read','grep','find','ls','send']],
      ['deep-worker',['read','grep','find','ls','bash','edit','write','send']]]) {
    const wire=await server(()=>assert.fail('no network is needed for tool registration'));
    const restore=environment(role,wire.socket,'current-child-task');
    try {
      const {default:bridge}=await import(`../worker-bridge.ts?leaf=${role}`);
      const e=extension(),c=context();bridge(e.pi);
      await e.fire('session_start',{},c.ctx);
      assert.deepEqual(e.active(),expected);
      for(const name of ['delegate','wait','cancel','task_status','session_status','steer','follow_up']) {
        assert.equal(e.tools.has(name),false,`${role} must not register ${name}`);
        const [decision]=await e.fire('tool_call',{toolName:name},c.ctx);
        assert.equal(decision?.block,true);
      }
      const event={systemPromptOptions:{}};
      const [before]=await e.fire('before_agent_start',event,c.ctx);
      assert.ok(before.systemPrompt.includes('current-child-task'));
      assert.ok(before.systemPrompt.includes('send({task_id:"current-child-task"'));
      assert.ok(before.systemPrompt.includes('direct parent'));
      const blocked=await e.tools.get('send').execute('send-call',
        {task_id:'sibling-task',message:'must not leave process',mode:'steer'},undefined,undefined,c.ctx);
      assert.equal(blocked.isError,true);
      assert.equal(blocked.details.delivery_status,'not_sent');
      assert.equal(wire.frames.length,0,'sibling targeting is rejected before connection or wire write');
      await e.fire('session_shutdown',{},c.ctx);
    } finally {restore();await wire.close();}
  }
});

test('leaf send uplinks only its trusted task on the wire and preserves native receipts',async()=>{
  const wire=await server((socket,frame)=>{
    if(frame.method==='input_open')return reply(socket,frame.id,{activation:1});
    assert.equal(frame.method,'send');
    reply(socket,frame.id,{task_id:frame.params.task_id,rpc_id:'dokana-input-8',disposition:'queued'});
  });
  const restore=environment('oracle',wire.socket,'oracle-current-task');
  try {
    const {default:bridge}=await import('../worker-bridge.ts?leaf=uplink');
    const e=extension(),c=context();bridge(e.pi);await e.fire('session_start',{},c.ctx);
    await e.fire('agent_start',{},c.ctx);
    const result=await e.tools.get('send').execute('send-call',
      {task_id:'oracle-current-task',message:'halfway through analysis',mode:'follow_up'},undefined,undefined,c.ctx);
    assert.equal(result.isError,undefined);
    assert.deepEqual(result.details,{task_id:'oracle-current-task',rpc_id:'dokana-input-8',disposition:'queued'});
    assert.equal(wire.frames.length,2);
    assert.deepEqual(wire.frames[1].params,{task_id:'oracle-current-task',message:'halfway through analysis',mode:'follow_up'});
    assert.equal('anchors' in wire.frames[1].params,false);
    await e.fire('session_shutdown',{},c.ctx);
  } finally {restore();await wire.close();}
});

test('worker lifecycle boundaries and send share the authenticated active connection',async()=>{
  const wire=await server((socket,frame)=>{
    if(frame.method==='input_open')return reply(socket,frame.id,{activation:7});
    if(frame.method==='input_fence')return reply(socket,frame.id,{ok:true});
    if(frame.method==='send')return reply(socket,frame.id,{task_id:frame.params.task_id,
      rpc_id:'dokana-input-12',disposition:'queued'});
    assert.fail(`unexpected ${frame.method}`);
  });
  const restore=environment('explorer',wire.socket,'shared-connection-task');
  process.env.DOKANA_INPUT_BOUNDARIES='1';
  try {
    const {default:bridge}=await import('../worker-bridge.ts?leaf=shared-connection');
    const e=extension(),c=context();bridge(e.pi);
    await e.fire('session_start',{},c.ctx);
    await e.fire('agent_start',{},c.ctx);
    const sent=await e.tools.get('send').execute('send-call',
      {task_id:'shared-connection-task',message:'progress',mode:'steer'},undefined,undefined,c.ctx);
    assert.equal(sent.isError,undefined);
    await e.fire('agent_before_settle',{},c.ctx);
    assert.deepEqual(wire.frames.map(frame=>frame.method),['input_open','send','input_fence']);
    assert.deepEqual(wire.owners,[1,1,1],'one authenticated connection owns the activation and the send');
    await e.fire('session_shutdown',{},c.ctx);
  } finally {restore();await wire.close();}
});

test('a replacement socket cannot send or fence for a disconnected activation',async()=>{
  let first;
  const wire=await server((socket,frame)=>{
    if(frame.method==='input_open'){first=socket;return reply(socket,frame.id,{activation:7});}
    if(frame.method==='session_status')return reply(socket,frame.id,{sessions:[]});
    assert.fail(`unexpected ${frame.method}`);
  });
  const restore=environment('alfred',wire.socket,'parent');
  try {
    const {default:bridge}=await import('../worker-bridge.ts?disconnect');
    const e=extension(),c=context();bridge(e.pi); await e.fire('session_start',{},c.ctx);
    await e.fire('agent_start',{},c.ctx); first.destroy();
    await e.tools.get('session_status').execute('status',{},undefined,undefined,c.ctx);
    const failed=await e.tools.get('send').execute('send',{task_id:'parent',message:'lost',mode:'steer'},undefined,undefined,c.ctx);
    assert.equal(failed.details.delivery_status,'not_sent');
    await assert.rejects(e.fire('agent_before_settle',{},c.ctx),/no active worker transport/);
    assert.deepEqual(wire.owners,[1,2]);
    await e.fire('session_shutdown',{},c.ctx);
  } finally {restore();await wire.close();}
});

test('managed Alfred recovers stable-session identity and keeps delegate, status and send',async()=>{
  const status={session_id:'managed-session',identity:'explorer',last_task_id:'child-old',active_task_id:null,
    status:'completed',can_resume:false};
  const wire=await server((socket,frame)=>{
    if(frame.method==='input_open')return reply(socket,frame.id,{activation:1});
    if(frame.method==='session_status')return reply(socket,frame.id,status);
    if(frame.method==='delegate')return reply(socket,frame.id,{task_id:'child-new',session_id:'managed-session',
      request_id:frame.params.request_id,created:true});
    if(frame.method==='send')return reply(socket,frame.id,{task_id:frame.params.task_id,rpc_id:'dokana-input-19',disposition:'queued'});
    assert.fail(`unexpected ${frame.method}`);
  });
  const restore=environment('alfred',wire.socket,'parent-current-task');
  const home=await mkdtemp(join(tmpdir(),'dkr-managed-home-')),oldHome=process.env.HOME;
  process.env.HOME=home;
  try {
    await mkdir(join(home,'.pi/agent'),{recursive:true});
    await writeFile(join(home,'.pi/agent/pi-dokana.toml'),'[agents.explorer]\nmodel = "test/explorer"\nthinking = "medium"\n');
    const {default:bridge}=await import('../worker-bridge.ts?managed=session');
    const e=extension(),c=context(['delegate-call']);bridge(e.pi);
    await e.fire('session_start',{},c.ctx);
    assert.deepEqual(e.active(),['delegate','wait','session_status','send']);
    for(const name of ['task_status','cancel','steer','follow_up'])assert.equal(e.tools.has(name),false);
    const delegated=await e.tools.get('delegate').execute('delegate-call',
      {session_id:'managed-session',prompt:'continue managed work'},undefined,undefined,c.ctx);
    assert.deepEqual(JSON.parse(delegated.content[0].text),{task_id:'child-new',request_id:'managed-parent-pi:assistant:delegate-call',
      session_id:'managed-session'});
    const recovery=wire.frames.find(frame=>frame.method==='session_status');
    assert.deepEqual(recovery.params,{session_id:'managed-session'});
    const delegate=wire.frames.find(frame=>frame.method==='delegate');
    assert.equal(delegate.params.session_id,'managed-session');
    assert.equal(delegate.params.spec.identity,'explorer');
    assert.equal('anchors' in delegate.params,false);
    assert.equal('role' in delegate.params,false);

    await e.fire('agent_start',{},c.ctx);
    const sent=await e.tools.get('send').execute('send-call',
      {task_id:'child-new',message:'new constraint',mode:'steer'},undefined,undefined,c.ctx);
    assert.deepEqual(sent.details,{task_id:'child-new',rpc_id:'dokana-input-19',disposition:'queued'});
    const live=wire.frames.find(frame=>frame.method==='send');
    assert.deepEqual(live.params,{task_id:'child-new',message:'new constraint',mode:'steer'});
    const event={systemPromptOptions:{}};
    const [before]=await e.fire('before_agent_start',event,c.ctx);
    assert.ok(before.systemPrompt.includes('parent-current-task'));
    await e.fire('session_shutdown',{},c.ctx);
  } finally {process.env.HOME=oldHome;restore();await rm(home,{recursive:true,force:true});await wire.close();}
});
