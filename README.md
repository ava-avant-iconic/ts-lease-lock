# ts-lease-lock

> Distributed lease-based locking with TTL auto-expiry, renewal heartbeat, deadlock detection, and adapter-based storage for TypeScript.

## Why?

Coordinating concurrent access to shared resources is hard. `ts-lease-lock` provides a clean, type-safe lease abstraction with:

- **TTL-based auto-expiry** — locks never get stuck if a process crashes
- **Automatic renewal heartbeat** — keep long-running operations alive
- **Deadlock detection** — detect wait-for cycles before they grind everything to a halt
- **Adapter-based storage** — use the built-in in-memory adapter or plug in Redis/SQLite/Postgres
- **Zero dependencies** — only TypeScript and your chosen adapter

## Install

```bash
npm install ts-lease-lock
```

## Quick Start

```typescript
import { LeaseLockManager } from 'ts-lease-lock';

const lockManager = new LeaseLockManager();

// Acquire a lease (30s TTL by default)
const handle = await lockManager.acquire('my-resource', 'worker-1');
if (!handle) {
  console.log('Resource is locked!');
  process.exit(1);
}

try {
  // Do your work...
  await doExpensiveWork();

  // Or keep it alive with auto-renewal
  handle.startRenewal(); // renews at TTL/3 interval
} finally {
  handle.stopRenewal();
  await handle.release();
}
```

## Waiting for a Lock

```typescript
const handle = await lockManager.acquire('resource', 'worker-2', {
  ttlMs: 10_000,       // 10-second lease
  waitMs: 5_000,       // wait up to 5s for it
  pollIntervalMs: 100, // poll every 100ms
});
```

## Deadlock Detection

```typescript
const waitMap = new Map([
  ['worker-A', ['resource-X']], // worker-A is waiting for resource-X
  ['worker-B', ['resource-Y']], // worker-B is waiting for resource-Y
]);

const deadlocks = await lockManager.detectDeadlocks(waitMap);
if (deadlocks.length > 0) {
  console.warn('Deadlock detected!', deadlocks[0].cycle);
}
```

## Custom Storage Adapter

```typescript
import { LeaseStorageAdapter } from 'ts-lease-lock';

class RedisLeaseAdapter implements LeaseStorageAdapter {
  // Implement: setIfAbsent, get, remove, renew, listAll, listByOwner, sweepExpired, releaseByOwner
}

const manager = new LeaseLockManager(new RedisLeaseAdapter());
```

## API

### `LeaseLockManager`

| Method | Description |
|--------|-------------|
| `acquire(key, owner, opts?)` | Acquire a lease. Returns `LeaseHandle` or `null`. |
| `release(key, owner)` | Release a lease. Returns `boolean`. |
| `renew(key, owner, ttlMs?)` | Renew a lease's TTL. Returns updated `Lease` or `null`. |
| `isLocked(key)` | Check if a key is currently locked. |
| `getLease(key)` | Get the current lease for a key. |
| `leasesByOwner(owner)` | List all active leases for an owner. |
| `detectDeadlocks(waitMap)` | Detect wait-for cycles. Returns `DeadlockInfo[]`. |
| `onExpiry(callback)` | Register an expiry callback. |
| `cleanup()` | Manually sweep expired leases. |
| `releaseAllByOwner(owner)` | Release everything held by an owner. |
| `destroy()` | Stop background cleanup. Call on shutdown. |

### `LeaseHandle`

| Property/Method | Description |
|-----------------|-------------|
| `lease` | The underlying `Lease` object. |
| `isHeld` | Whether the lease is still active. |
| `remainingTtlMs` | Remaining TTL in ms. |
| `release()` | Release the lease. |
| `renew(ttlMs?)` | Manually renew. |
| `startRenewal(intervalMs?)` | Start auto-renewal heartbeat. |
| `stopRenewal()` | Stop auto-renewal. |

## License

MIT © AVANT-ICONIC
