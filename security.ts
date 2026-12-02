import { existsSync, readFileSync, writeFileSync, renameSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

// Only stable Google resource IDs are accepted. Display names are never identities.
export function senderAllowed(sender: any, ids: string[]): boolean {
  return sender?.type === 'HUMAN' && /^users\/\d+$/.test(sender?.name || '') && ids.includes(sender.name);
}
export function isWebhookOwned(message: any, botUser: string): boolean {
  return Boolean(botUser) && (message.annotations || []).some((a: any) =>
    a.type === 'USER_MENTION' && a.userMention?.user?.name === botUser);
}
export function validMessage(message: any, spaces: Set<string>): boolean {
  const space = message?.space?.name;
  return spaces.has(space) && typeof message?.name === 'string' &&
    message.name.startsWith(space + '/messages/') &&
    (!message.thread?.name || message.thread.name.startsWith(space + '/threads/'));
}
export class Inbox {
  private state: { pending: Record<string, any>; done: string[] };
  constructor(private path: string) {
    this.state = existsSync(path) ? JSON.parse(readFileSync(path, 'utf8')) : { pending: {}, done: [] };
  }
  private save() {
    mkdirSync(dirname(this.path), { recursive: true, mode: 0o700 });
    writeFileSync(this.path + '.tmp', JSON.stringify(this.state), { mode: 0o600 });
    renameSync(this.path + '.tmp', this.path);
  }
  enqueue(id: string, event: any) {
    if (this.state.done.includes(id) || this.state.pending[id]) return;
    this.state.pending[id] = event;
    this.save(); // Must succeed before Pub/Sub acknowledge.
  }
  entries(): [string, any][] { return Object.entries(this.state.pending); }
  complete(id: string) {
    delete this.state.pending[id];
    this.state.done.push(id);
    this.state.done = this.state.done.slice(-10000);
    this.save();
  }
}

// Google assigns a thread resource even to main-space root messages.
// Only threadReply proves the sender was replying inside a thread.
export function replyThreadFor(message: any, forceThread = false): string {
  return forceThread || message?.threadReply === true ? message?.thread?.name || '' : '';
}
