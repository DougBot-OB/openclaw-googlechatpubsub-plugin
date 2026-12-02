// OpenClaw 2026.11.1 exports this runtime module but omits its declaration file.
declare module 'openclaw/plugin-sdk/concurrency-runtime' {
  export function runInDetachedAsyncContext<T>(run: () => T): T;
}
