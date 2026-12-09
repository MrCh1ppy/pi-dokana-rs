import assert from 'node:assert/strict';
import { test } from 'node:test';
import { registerHooks } from 'node:module';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

const hook = registerHooks({resolve(id, ctx, next) {
  if (id === 'typebox') return {shortCircuit:true, url:'data:text/javascript,export const Type=new Proxy({}, {get:()=>()=>({})})'};
  if (id === '@earendil-works/pi-ai') return {shortCircuit:true,
    url:'data:text/javascript,export const getSupportedThinkingLevels=()=>["medium","high"]'};
  return next(id, ctx);
}});
const { registerFrontendTasks } = await import('../frontend-tasks.ts');
// Keep the Pi AI stub registered for resolveModel's runtime dynamic import.

async function fixture() {
  const home=await mkdtemp(join(tmpdir(),'dkr-home-')), oldHome=process.env.HOME;
  process.env.HOME=home;
  await mkdir(join(home,'.pi/agent'),{recursive:true});
  await writeFile(join(home,'.pi/agent/pi-dokana.toml'),'[agents.explorer]\nmodel = "test/explorer"\nthinking = "medium"\n');
  const history=join(home,'history'); await writeFile(history,'');
  const calls=[], tools=new Map(), handlers=new Map();
  let entries=[
    {id:'legacy-anchor',type:'custom',customType:'dokana:request',data:{session:'pi-root',request_id:'legacy-request'}},
    {id:'legacy-result',type:'message',message:{role:'toolResult',toolName:'delegate',isError:false,
      details:{session:'pi-root',anchor:'legacy-anchor',task_id:'old-task'}}},
    {id:'assistant',type:'message',message:{role:'assistant',content:[
      {type:'toolCall',id:'new-call',name:'delegate'},
      {type:'toolCall',id:'continue-call',name:'delegate'},
      {type:'toolCall',id:'legacy-call',name:'delegate'},
      {type:'toolCall',id:'conflict-call',name:'delegate'},
    ]}},
  ];
  const status={session_id:'stable-session',identity:'explorer',last_task_id:'old-task',active_task_id:null,
    status:'completed',can_resume:false};
  const client={
    async call(method,params) {
      calls.push({method,params});
      if (method==='session_status') return params.session_id ? status : {sessions:[status]};
      if (method==='delegate') return {task_id:`task-${calls.filter(c=>c.method==='delegate').length}`,
        session_id:params.session_id||'stable-session',request_id:params.request_id,created:true};
      throw new Error(`unexpected ${method}`);
    },
    close(){},
  };
  const pi={
    on(name,handler){const list=handlers.get(name)||[];list.push(handler);handlers.set(name,list);},
    registerTool(tool){tools.set(tool.name,tool);},
    appendEntry(customType,data){entries.push({id:`request-${entries.length}`,type:'custom',customType,data});},
  };
  const ctx={
    isIdle:()=>false,
    modelRegistry:{find(provider,id){return provider==='test'&&id==='explorer'?{provider,id}:undefined;}},
    sessionManager:{getSessionFile:()=>history,getSessionId:()=> 'pi-root',getBranch:()=>entries,
      getLeafId:()=>entries.at(-1)?.id},
    ui:{notify(){}},
  };
  const front=registerFrontendTasks(pi,{liveUplink:false,createClient:()=>client});
  front.start(ctx);
  const execute=(name,callId,input)=>tools.get(name).execute(callId,input,undefined,undefined,ctx);
  return {home,oldHome,front,calls,execute,
    async close(){front.close();process.env.HOME=oldHome;await rm(home,{recursive:true,force:true});}};
}

test('direct Alfred supports new, stable-session and legacy delegation with trusted anchors',async()=>{
  const f=await fixture();
  try {
    const fresh=await f.execute('delegate','new-call',{role:'explorer',prompt:'  inspect this workspace  '});
    const freshBody=JSON.parse(fresh.content[0].text);
    assert.deepEqual(Object.keys(freshBody).sort(),['request_id','session_id','task_id']);
    assert.equal(freshBody.session_id,'stable-session');
    const first=f.calls.find(call=>call.method==='delegate');
    assert.equal(first.params.spec.identity,'explorer');
    assert.equal(first.params.spec.model,'test/explorer');
    assert.equal(first.params.prompt,'inspect this workspace');
    assert.equal('role' in first.params,false);
    assert.ok(first.params.anchor && first.params.anchors.includes('legacy-anchor'));

    // A false can_resume is an engine snapshot, not a TS rejection. The stable
    // selector recovers the role and model policy before authoritative delegate.
    const continued=await f.execute('delegate','continue-call',{session_id:'stable-session',prompt:'continue'});
    assert.equal(JSON.parse(continued.content[0].text).session_id,'stable-session');
    const recovery=f.calls.find(call=>call.method==='session_status');
    assert.equal(recovery.params.session_id,'stable-session');
    assert.ok(Array.isArray(recovery.params.anchors));
    const second=f.calls.filter(call=>call.method==='delegate')[1];
    assert.equal(second.params.session_id,'stable-session');
    assert.equal(second.params.spec.identity,'explorer');
    assert.equal('role' in second.params,false);
    assert.equal('task_id' in second.params,false);

    const legacy=await f.execute('delegate','legacy-call',{role:'explorer',task_id:'old-task',prompt:'legacy continue'});
    assert.ok(JSON.parse(legacy.content[0].text).task_id);
    const third=f.calls.filter(call=>call.method==='delegate')[2];
    assert.equal(third.params.task_id,'old-task');
    assert.equal('session_id' in third.params,false);
    assert.equal(third.params.spec.identity,'explorer');

    const before=f.calls.length;
    await assert.rejects(f.execute('delegate','conflict-call',
      {session_id:'stable-session',role:'explorer',prompt:'ambiguous'}),/omit role/);
    await assert.rejects(f.execute('delegate','conflict-call',
      {session_id:'stable-session',task_id:'old-task',prompt:'ambiguous'}),/only one/);
    await assert.rejects(f.execute('delegate','legacy-call',{role:'explorer',task_id:'hidden-task',prompt:'hidden'}),/not on this branch/);
    assert.equal(f.calls.length,before,'conflicting selectors and hidden legacy tasks never reach the engine');
    assert.equal(f.calls.at(-1).method,'delegate');
  } finally { await f.close(); }
});

test('session_status exposes the engine snapshot and list shape without local resume decisions',async()=>{
  const f=await fixture();
  try {
    const single=await f.execute('session_status','status-call',{session_id:'stable-session'});
    assert.deepEqual(single.details,{session_id:'stable-session',identity:'explorer',last_task_id:'old-task',
      active_task_id:null,status:'completed',can_resume:false});
    const list=await f.execute('session_status','status-list',{});
    assert.deepEqual(list.details,{sessions:[single.details]});
    const [one,all]=f.calls;
    assert.equal(one.params.session_id,'stable-session');
    assert.ok(one.params.anchors.includes('legacy-anchor'));
    assert.equal('session_id' in all.params,false);
    assert.ok(all.params.anchors.includes('legacy-anchor'));
  } finally { await f.close(); }
});
