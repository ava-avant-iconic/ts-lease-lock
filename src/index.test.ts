import {
  LeaseLockManager,
  InMemoryLeaseAdapter,
  LeaseStatus,
  type Lease,
  type LeaseStorageAdapter,
} from './index';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/** Create a manager with short TTLs for expiry testing. */
function makeManager(ttlMs = 200, cleanupMs = 100): LeaseLockManager {
  return new LeaseLockManager(new InMemoryLeaseAdapter(), {
    defaultTtlMs: ttlMs,
    autoCleanup: false,
    cleanupIntervalMs: cleanupMs,
  });
}

// ---------------------------------------------------------------------------
// InMemoryLeaseAdapter
// ---------------------------------------------------------------------------

describe('InMemoryLeaseAdapter', () => {
  let adapter: InMemoryLeaseAdapter;

  beforeEach(() => {
    adapter = new InMemoryLeaseAdapter();
  });

  test('setIfAbsent stores a new lease', async () => {
    const lease: Lease = {
      key: 'r1',
      owner: 'alice',
      acquiredAt: Date.now(),
      expiresAt: Date.now() + 5000,
      status: LeaseStatus.Active,
    };
    await expect(adapter.setIfAbsent(lease)).resolves.toBe(true);
  });

  test('setIfAbsent rejects duplicate active key', async () => {
    const lease: Lease = {
      key: 'r1',
      owner: 'alice',
      acquiredAt: Date.now(),
      expiresAt: Date.now() + 5000,
      status: LeaseStatus.Active,
    };
    await adapter.setIfAbsent(lease);
    const lease2: Lease = { ...lease, owner: 'bob' };
    await expect(adapter.setIfAbsent(lease2)).resolves.toBe(false);
  });

  test('setIfAbsent allows overwriting expired lease', async () => {
    const lease: Lease = {
      key: 'r1',
      owner: 'alice',
      acquiredAt: Date.now() - 2000,
      expiresAt: Date.now() - 1000,
      status: LeaseStatus.Active,
    };
    await adapter.setIfAbsent(lease);
    const lease2: Lease = { ...lease, owner: 'bob', expiresAt: Date.now() + 5000 };
    await expect(adapter.setIfAbsent(lease2)).resolves.toBe(true);
  });

  test('get returns null for unknown key', async () => {
    await expect(adapter.get('unknown')).resolves.toBeNull();
  });

  test('remove returns false for wrong owner', async () => {
    const lease: Lease = {
      key: 'r1',
      owner: 'alice',
      acquiredAt: Date.now(),
      expiresAt: Date.now() + 5000,
      status: LeaseStatus.Active,
    };
    await adapter.setIfAbsent(lease);
    await expect(adapter.remove('r1', 'bob')).resolves.toBe(false);
  });

  test('remove succeeds for correct owner', async () => {
    const lease: Lease = {
      key: 'r1',
      owner: 'alice',
      acquiredAt: Date.now(),
      expiresAt: Date.now() + 5000,
      status: LeaseStatus.Active,
    };
    await adapter.setIfAbsent(lease);
    await expect(adapter.remove('r1', 'alice')).resolves.toBe(true);
  });

  test('renew extends expiry', async () => {
    const lease: Lease = {
      key: 'r1',
      owner: 'alice',
      acquiredAt: Date.now(),
      expiresAt: Date.now() + 1000,
      status: LeaseStatus.Active,
    };
    await adapter.setIfAbsent(lease);
    const renewed = await adapter.renew('r1', 'alice', 5000);
    expect(renewed).not.toBeNull();
    expect(renewed!.expiresAt).toBeGreaterThan(lease.expiresAt);
  });

  test('renew fails for wrong owner', async () => {
    const lease: Lease = {
      key: 'r1',
      owner: 'alice',
      acquiredAt: Date.now(),
      expiresAt: Date.now() + 1000,
      status: LeaseStatus.Active,
    };
    await adapter.setIfAbsent(lease);
    await expect(adapter.renew('r1', 'bob', 5000)).resolves.toBeNull();
  });

  test('listByOwner returns only active non-expired leases', async () => {
    const now = Date.now();
    await adapter.setIfAbsent({
      key: 'r1', owner: 'alice', acquiredAt: now, expiresAt: now + 5000, status: LeaseStatus.Active,
    });
    await adapter.setIfAbsent({
      key: 'r2', owner: 'alice', acquiredAt: now - 2000, expiresAt: now - 1000, status: LeaseStatus.Active,
    });
    await adapter.setIfAbsent({
      key: 'r3', owner: 'bob', acquiredAt: now, expiresAt: now + 5000, status: LeaseStatus.Active,
    });
    const alice = await adapter.listByOwner('alice');
    expect(alice).toHaveLength(1);
    expect(alice[0].key).toBe('r1');
  });

  test('sweepExpired removes expired leases', async () => {
    const now = Date.now();
    await adapter.setIfAbsent({
      key: 'r1', owner: 'alice', acquiredAt: now - 2000, expiresAt: now - 1000, status: LeaseStatus.Active,
    });
    await adapter.setIfAbsent({
      key: 'r2', owner: 'bob', acquiredAt: now, expiresAt: now + 5000, status: LeaseStatus.Active,
    });
    const swept = await adapter.sweepExpired();
    expect(swept).toBe(1);
    await expect(adapter.get('r1')).resolves.toBeNull();
  });

  test('releaseByOwner removes all leases for an owner', async () => {
    const now = Date.now();
    await adapter.setIfAbsent({
      key: 'r1', owner: 'alice', acquiredAt: now, expiresAt: now + 5000, status: LeaseStatus.Active,
    });
    await adapter.setIfAbsent({
      key: 'r2', owner: 'alice', acquiredAt: now, expiresAt: now + 5000, status: LeaseStatus.Active,
    });
    const released = await adapter.releaseByOwner('alice');
    expect(released).toEqual(expect.arrayContaining(['r1', 'r2']));
  });
});

// ---------------------------------------------------------------------------
// LeaseLockManager — Acquire / Release
// ---------------------------------------------------------------------------

describe('LeaseLockManager', () => {
  let manager: LeaseLockManager;

  beforeEach(() => {
    manager = makeManager();
  });

  afterEach(() => {
    manager.destroy();
  });

  test('acquire returns a lease handle', async () => {
    const handle = await manager.acquire('resource-1', 'worker-a');
    expect(handle).not.toBeNull();
    expect(handle!.lease.key).toBe('resource-1');
    expect(handle!.lease.owner).toBe('worker-a');
    expect(handle!.isHeld).toBe(true);
  });

  test('acquire on already-locked key returns null', async () => {
    await manager.acquire('resource-1', 'worker-a');
    const handle = await manager.acquire('resource-1', 'worker-b');
    expect(handle).toBeNull();
  });

  test('release a held lease', async () => {
    const handle = await manager.acquire('resource-1', 'worker-a');
    expect(handle).not.toBeNull();
    const ok = await handle!.release();
    expect(ok).toBe(true);
    expect(handle!.isHeld).toBe(false);
  });

  test('release already-released lease is no-op', async () => {
    const handle = await manager.acquire('resource-1', 'worker-a');
    await handle!.release();
    const ok = await handle!.release();
    expect(ok).toBe(false);
  });

  test('can re-acquire after release', async () => {
    const handle = await manager.acquire('resource-1', 'worker-a');
    await handle!.release();
    const handle2 = await manager.acquire('resource-1', 'worker-b');
    expect(handle2).not.toBeNull();
    expect(handle2!.lease.owner).toBe('worker-b');
  });

  test('acquire with waitMs waits for release', async () => {
    const handle = await manager.acquire('resource-1', 'worker-a', { ttlMs: 5000 });
    // Release after 50ms
    setTimeout(() => handle!.release(), 50);
    const handle2 = await manager.acquire('resource-1', 'worker-b', {
      waitMs: 500,
      pollIntervalMs: 20,
    });
    expect(handle2).not.toBeNull();
    expect(handle2!.lease.owner).toBe('worker-b');
  });

  test('acquire with waitMs times out', async () => {
    await manager.acquire('resource-1', 'worker-a', { ttlMs: 5000 });
    const handle2 = await manager.acquire('resource-1', 'worker-b', {
      waitMs: 50,
      pollIntervalMs: 10,
    });
    expect(handle2).toBeNull();
  });
});

// ---------------------------------------------------------------------------
// LeaseLockManager — Renewal
// ---------------------------------------------------------------------------

describe('LeaseLockManager renewal', () => {
  let manager: LeaseLockManager;

  beforeEach(() => {
    manager = makeManager(200);
  });

  afterEach(() => {
    manager.destroy();
  });

  test('manual renew extends the lease', async () => {
    const handle = await manager.acquire('r1', 'w1', { ttlMs: 200 });
    expect(handle).not.toBeNull();
    const remaining = handle!.remainingTtlMs;
    const updated = await handle!.renew(2000);
    expect(updated).not.toBeNull();
    expect(handle!.remainingTtlMs).toBeGreaterThan(remaining);
  });

  test('renew fails after release', async () => {
    const handle = await manager.acquire('r1', 'w1');
    await handle!.release();
    const result = await handle!.renew(1000);
    expect(result).toBeNull();
  });

  test('startRenewal / stopRenewal heartbeat', async () => {
    const handle = await manager.acquire('r1', 'w1', { ttlMs: 200 });
    handle!.startRenewal(50);
    await sleep(300);
    handle!.stopRenewal();
    // The lease should still be held because of renewal
    expect(handle!.isHeld).toBe(true);
    const locked = await manager.isLocked('r1');
    expect(locked).toBe(true);
    await handle!.release();
  });
});

// ---------------------------------------------------------------------------
// LeaseLockManager — Queries
// ---------------------------------------------------------------------------

describe('LeaseLockManager queries', () => {
  let manager: LeaseLockManager;

  beforeEach(() => {
    manager = makeManager(5000);
  });

  afterEach(() => {
    manager.destroy();
  });

  test('isLocked returns true for active lease', async () => {
    await manager.acquire('r1', 'w1');
    await expect(manager.isLocked('r1')).resolves.toBe(true);
  });

  test('isLocked returns false for unknown key', async () => {
    await expect(manager.isLocked('unknown')).resolves.toBe(false);
  });

  test('isLocked returns false after release', async () => {
    const handle = await manager.acquire('r1', 'w1');
    await handle!.release();
    await expect(manager.isLocked('r1')).resolves.toBe(false);
  });

  test('leasesByOwner returns only the owner\'s active leases', async () => {
    await manager.acquire('r1', 'alice');
    await manager.acquire('r2', 'alice');
    await manager.acquire('r3', 'bob');
    const aliceLeases = await manager.leasesByOwner('alice');
    expect(aliceLeases).toHaveLength(2);
  });

  test('listAll returns all leases', async () => {
    await manager.acquire('r1', 'alice');
    await manager.acquire('r2', 'bob');
    const all = await manager.listAll();
    expect(all.length).toBeGreaterThanOrEqual(2);
  });
});

// ---------------------------------------------------------------------------
// LeaseLockManager — Deadlock Detection
// ---------------------------------------------------------------------------

describe('LeaseLockManager deadlock detection', () => {
  let manager: LeaseLockManager;

  beforeEach(() => {
    manager = makeManager(5000);
  });

  afterEach(() => {
    manager.destroy();
  });

  test('detects simple two-owner cycle', async () => {
    // alice holds r1, bob holds r2
    await manager.acquire('r1', 'alice');
    await manager.acquire('r2', 'bob');
    // alice waits for r2 (held by bob), bob waits for r1 (held by alice)
    const waitMap = new Map<string, string[]>([
      ['alice', ['r2']],
      ['bob', ['r1']],
    ]);
    const deadlocks = await manager.detectDeadlocks(waitMap);
    expect(deadlocks.length).toBeGreaterThanOrEqual(1);
    expect(deadlocks[0].cycle.length).toBeGreaterThanOrEqual(2);
  });

  test('no deadlock when no cycles', async () => {
    await manager.acquire('r1', 'alice');
    const waitMap = new Map<string, string[]>([
      ['bob', ['r1']],
    ]);
    const deadlocks = await manager.detectDeadlocks(waitMap);
    expect(deadlocks).toHaveLength(0);
  });

  test('no deadlock with empty wait map', async () => {
    const deadlocks = await manager.detectDeadlocks(new Map());
    expect(deadlocks).toHaveLength(0);
  });
});

// ---------------------------------------------------------------------------
// LeaseLockManager — Cleanup & Expiry
// ---------------------------------------------------------------------------

describe('LeaseLockManager cleanup & expiry', () => {
  test('cleanup sweeps expired leases', async () => {
    const manager = makeManager(50);
    await manager.acquire('r1', 'w1', { ttlMs: 50 });
    await sleep(80);
    const count = await manager.cleanup();
    expect(count).toBeGreaterThanOrEqual(1);
    await expect(manager.isLocked('r1')).resolves.toBe(false);
    manager.destroy();
  });

  test('onExpiry callback is invoked', async () => {
    const manager = makeManager(50);
    const expired: Lease[] = [];
    manager.onExpiry((lease) => expired.push(lease));
    await manager.acquire('r1', 'w1', { ttlMs: 50 });
    await sleep(80);
    await manager.cleanup();
    expect(expired.length).toBeGreaterThanOrEqual(1);
    expect(expired[0].key).toBe('r1');
    manager.destroy();
  });

  test('releaseAllByOwner releases all leases for that owner', async () => {
    const manager = makeManager(5000);
    await manager.acquire('r1', 'alice');
    await manager.acquire('r2', 'alice');
    await manager.acquire('r3', 'bob');
    const keys = await manager.releaseAllByOwner('alice');
    expect(keys).toEqual(expect.arrayContaining(['r1', 'r2']));
    await expect(manager.isLocked('r1')).resolves.toBe(false);
    await expect(manager.isLocked('r3')).resolves.toBe(true);
    manager.destroy();
  });
});

// ---------------------------------------------------------------------------
// LeaseLockManager — Custom Adapter
// ---------------------------------------------------------------------------

describe('custom adapter', () => {
  test('manager works with a custom adapter', async () => {
    const custom: LeaseStorageAdapter = new InMemoryLeaseAdapter();
    const manager = new LeaseLockManager(custom, { defaultTtlMs: 5000, autoCleanup: false });
    const handle = await manager.acquire('r1', 'w1');
    expect(handle).not.toBeNull();
    await expect(manager.isLocked('r1')).resolves.toBe(true);
    await handle!.release();
    await expect(manager.isLocked('r1')).resolves.toBe(false);
    manager.destroy();
  });
});

// ---------------------------------------------------------------------------
// LeaseStatus enum
// ---------------------------------------------------------------------------

describe('LeaseStatus enum', () => {
  test('has expected values', () => {
    expect(LeaseStatus.Active).toBe('active');
    expect(LeaseStatus.Expired).toBe('expired');
    expect(LeaseStatus.Released).toBe('released');
  });
});
