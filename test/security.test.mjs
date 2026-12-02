import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { buildSync } from 'esbuild';
const dir = mkdtempSync(join(tmpdir(), 'gchat-security-'));
buildSync({entryPoints:['security.ts'], outfile:join(dir,'security.mjs'), platform:'node', format:'esm'});
const { senderAllowed, isWebhookOwned, validMessage, Inbox, replyThreadFor } = await import(join(dir,'security.mjs'));
const spaces = new Set(['spaces/test']);
test('only allowlisted stable human IDs; reject display names and bots', () => {
 assert.equal(senderAllowed({name:'users/123',type:'HUMAN'},['users/123']),true);
 for (const sender of [{name:'users/999',type:'HUMAN'},{name:'Olly',type:'HUMAN'},{name:'users/123',type:'BOT'},{}])
   assert.equal(senderAllowed(sender,['users/123']),false);
 assert.equal(senderAllowed({name:'users/123',type:'HUMAN'},[]),false);
});
test('bot mentions belong to webhook; other mentions stay in Pub/Sub', () => {
 const message = {annotations:[{type:'USER_MENTION',userMention:{user:{name:'users/123'}}}]};
 assert.equal(isWebhookOwned(message,'users/123'),true);
 assert.equal(isWebhookOwned(message,'users/999'),false);
 assert.equal(isWebhookOwned({},'users/123'),false);
});
test('validate space, message and thread resource boundaries', () => {
 const msg = {name:'spaces/test/messages/abc',space:{name:'spaces/test'},thread:{name:'spaces/test/threads/abc'}};
 assert.equal(validMessage(msg,spaces),true);
 assert.equal(validMessage({...msg,name:'spaces/other/messages/abc'},spaces),false);
 assert.equal(validMessage({...msg,thread:{name:'spaces/other/threads/x'}},spaces),false);
 assert.equal(validMessage({...msg,space:{name:'spaces/other'}},spaces),false);
 assert.equal(validMessage(null,spaces),false);
});
test('persist before ack, survive restart and suppress completed redeliveries', () => {
 const path = join(dir,'inbox.json');
 const inbox = new Inbox(path);
 inbox.enqueue('msg',{text:'one'});
 inbox.enqueue('msg',{text:'duplicate'});
 assert.deepEqual(new Inbox(path).entries(),[['msg',{text:'one'}]]);
 const restarted = new Inbox(path); restarted.complete('msg');
 const again = new Inbox(path); again.enqueue('msg',{text:'redelivery'});
 assert.deepEqual(again.entries(),[]);
});
test('corrupt journal fails closed rather than dropping pending events', () => {
 const path=join(dir,'corrupt.json'); writeFileSync(path,'broken');
 assert.throws(()=>new Inbox(path));
});

test('root messages stay in main space; only actual thread replies retain thread', () => {
 const root = {thread:{name:'spaces/test/threads/abc'},threadReply:false};
 assert.equal(replyThreadFor(root), '');
 assert.equal(replyThreadFor({...root,threadReply:true}), root.thread.name);
 assert.equal(replyThreadFor({thread:root.thread}), '');
 assert.equal(replyThreadFor(root,true), root.thread.name);
});
