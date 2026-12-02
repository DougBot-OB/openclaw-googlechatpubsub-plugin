import { test } from 'node:test';
import assert from 'node:assert/strict';
import {loadModuleUnderTest} from './helpers/harness.mjs';
const m=await loadModuleUnderTest();
const sender={name:'users/123',type:'HUMAN'};
const policy={enabled:true,groupPolicy:'allowlist',groupAllowFrom:['someone@example.com'],groups:{'spaces/test':{enabled:true,users:['someone@example.com']}}};
const c={allowedSenderIds:['users/123'],senderEmails:{'users/123':'someone@example.com'}};
test('native group and global allowlists must both permit the verified identity',()=>{
 m.__setPolicy(c,policy); assert.equal(m.currentSenderAllowed(sender,'spaces/test'),true);
 m.__setPolicy(c,{...policy,groupAllowFrom:[]}); assert.equal(m.currentSenderAllowed(sender,'spaces/test'),false);
 m.__setPolicy(c,{...policy,groups:{'spaces/test':{users:[]}}}); assert.equal(m.currentSenderAllowed(sender,'spaces/test'),false);
});
test('disabling native space or removing source policy revokes access',()=>{
 for(const native of [undefined,{...policy,enabled:false},{...policy,groupPolicy:'open'},{...policy,groups:{'spaces/test':{enabled:false,users:policy.groupAllowFrom}}}]) {
  m.__setPolicy(c,native); assert.equal(m.currentSenderAllowed(sender,'spaces/test'),false);
 }
});
test('ID not pinned in receiver cannot inherit broad native permissions',()=>{
 m.__setPolicy(c,policy); assert.equal(m.currentSenderAllowed({...sender,name:'users/999'},'spaces/test'),false);
 assert.equal(m.currentSenderAllowed(sender,'spaces/unconfigured'),false);
});
test('exclusive ingress requires native group webhook off while retaining allowlists',()=>{
 const exclusive={...c,ownSpaceIngress:true};
 m.__setPolicy(exclusive,policy);assert.equal(m.currentSenderAllowed(sender,'spaces/test'),false);
 const paused={...policy,groups:{'spaces/test':{enabled:false,users:policy.groupAllowFrom}}};
 m.__setPolicy(exclusive,paused);assert.equal(m.currentSenderAllowed(sender,'spaces/test'),true);
 m.__setPolicy(exclusive,{...paused,groupAllowFrom:[]});assert.equal(m.currentSenderAllowed(sender,'spaces/test'),false);
});
