import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,existsSync,readFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {loadModuleUnderTest} from './helpers/harness.mjs';
const m=await loadModuleUnderTest();
const c={projectId:'test',topicId:'topic',subscriptionId:'sub',botUser:'users/999',allowedSenderIds:['users/123'],bindings:[{space:'spaces/test',agents:[]}]};
const native={enabled:true,groupPolicy:'allowlist',groupAllowFrom:['users/123'],groups:{'spaces/test':{users:['users/123']}}};
const event={message:{name:'spaces/test/messages/abc',space:{name:'spaces/test'},sender:{name:'users/123',type:'HUMAN'},text:'hello'}};
const wire=(data=event)=>({ackId:'ack',message:{data:Buffer.from(JSON.stringify(data)).toString('base64'),attributes:{'ce-type':'google.workspace.chat.message.v1.created'}}});
const response=(data,status=200)=>new Response(JSON.stringify(data),{status});
function setup(){const path=join(mkdtempSync(join(tmpdir(),'receiver-')),'inbox.json');m.__setReceiver(c,native,path);return path;}
test('receiver saves accepted event before ACK and deduplicates redelivery',async()=>{
 const path=setup();let acks=0;const original=globalThis.fetch;
 globalThis.fetch=async(url)=>{
  if(url.endsWith(':pull'))return response({receivedMessages:[wire()]});
  if(url.endsWith(':acknowledge')){assert.equal(existsSync(path),true);const state=JSON.parse(readFileSync(path));if(!acks)assert.ok(state.pending[event.message.name]);acks++;return response({});}
  throw Error('Unexpected network call');
 };
 try{await m.pollOnce();await m.pollOnce();assert.equal(acks,2);const state=JSON.parse(readFileSync(path));assert.deepEqual(state.pending,{});assert.deepEqual(state.done,[event.message.name]);}finally{globalThis.fetch=original;}
});
test('failed ACK retains journal for restart recovery',async()=>{
 const path=setup();const original=globalThis.fetch;
 globalThis.fetch=async(url)=>url.endsWith(':pull')?response({receivedMessages:[wire()]}):response({},503);
 try{await m.pollOnce();assert.ok(JSON.parse(readFileSync(path)).pending[event.message.name]);}finally{globalThis.fetch=original;}
});
test('unauthorized human is ACKed but never journaled or dispatched',async()=>{
 const path=setup();let acks=0;const original=globalThis.fetch;
 globalThis.fetch=async(url)=>{if(url.endsWith(':pull'))return response({receivedMessages:[wire({...event,message:{...event.message,sender:{name:'users/444',type:'HUMAN'}}})]});acks++;return response({});};
 try{await m.pollOnce();assert.equal(acks,1);assert.equal(existsSync(path),false);}finally{globalThis.fetch=original;}
});
test('stock webhook owns bot mentions; Pub/Sub acknowledges without dispatch',async()=>{
 const path=setup();const original=globalThis.fetch;
 globalThis.fetch=async(url)=>url.endsWith(':pull')?response({receivedMessages:[wire({...event,message:{...event.message,annotations:[{type:'USER_MENTION',userMention:{user:{name:'users/999'}}}]}})]}):response({});
 try{await m.pollOnce();assert.equal(existsSync(path),false);}finally{globalThis.fetch=original;}
});
test('poll overlap is suppressed while a network pull is in flight',async()=>{
 setup();const original=globalThis.fetch;let release;let calls=0;
 globalThis.fetch=()=>{calls++;return new Promise(r=>release=()=>r(response({})));};
 try{const first=m.pollOnce();await Promise.resolve();await m.pollOnce();assert.equal(calls,1);release();await first;}finally{globalThis.fetch=original;}
});
test('Workspace renewal filters exact target, PATCHes TTL, and confirms operation',async()=>{
 setup();const original=globalThis.fetch;const calls=[];
 globalThis.fetch=async(url,options)=>{
  calls.push([url,options]);
  if(options.method==='PATCH')return response({done:true,response:{name:'subscriptions/test',expireTime:new Date(Date.now()+14400000).toISOString(),state:'ACTIVE'}});
  const u=new URL(url);assert.equal(u.searchParams.get('filter'),'event_types:"google.workspace.chat.message.v1.created" AND target_resource="//chat.googleapis.com/spaces/test"');
  return response({subscriptions:[{name:'subscriptions/test',targetResource:'//chat.googleapis.com/spaces/test',notificationEndpoint:{pubsubTopic:'projects/test/topics/topic'},eventTypes:['google.workspace.chat.message.v1.created'],state:'ACTIVE',expireTime:new Date().toISOString()}]});
 };
 try{await m.ensureSubscription('spaces/test','mock');assert.equal(calls.length,2);assert.equal(calls[1][1].method,'PATCH');assert.equal(JSON.parse(calls[1][1].body).ttl,'14400s');}finally{globalThis.fetch=original;}
});
