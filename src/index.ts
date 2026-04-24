// ============================================================================
// ts-lease-lock — Distributed lease-based locking with TTL, renewal & deadlock
// detection for TypeScript. Adapter-based storage (in-memory included).
// ============================================================================

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/** Unique identifier for a lease holder / owner. */
export type OwnerId = string;

/** Unique key identifying the resource being locked. */
export type LockKey = string;

/** Status of a lease at a point in time. */
export enum LeaseStatus {
  /** Lease is held and has not expired. */
  Active = 'active',
  /** Lease TTL has expired and is no longer valid. */
  Expired = 'expired',
  /** Lease was explicitly released. */
  Released = 'released',
}

/** Metadata for an active or expired lease. */
export interface Lease {
  /** The resource key this lease guards. */
  key: LockKey;
  /** The owner who holds this lease. */
  owner: OwnerId;
  /** Epoch-ms when the lease was acquired. */
  acquiredAt: number;
  /** Epoch-ms when the lease expires (acquiredAt + ttlMs). */
  expiresAt: number;
  /** Current status of the lease. */
  status: LeaseStatus;
}

/** Information about a detected deadlock cycle. */
export interface DeadlockInfo {
  /** Ordered list of owners forming the cycle: owner[0] → owner[1] → … → owner[0]. */
  cycle: OwnerId[];
  /** The keys involved in the cycle, parallel to the `cycle` array. */
  keys: LockKey[];
}

/** Options for acquiring a lease. */
export interface AcquireOptions {
  /** Time-to-live in milliseconds before the lease auto-expires. Default: 30_000. */
  ttlMs?: number;
  /** Maximum time in ms to wait for the lease if it's held by someone else. Default: 0 (no wait). */
  waitMs?: number;
  /** Polling interval in ms while waiting. Default: 100. */
  pollIntervalMs?: number;
}

/** Options for creating the LeaseLock manager. */
export interface LeaseLockOptions {
  /** Default TTL in ms when not specified per-acquire. Default: 30_000. */
  defaultTtlMs?: number;
  /** Whether to automatically sweep expired leases on every operation. Default: true. */
  autoCleanup?: boolean;
  /** Interval in ms for automatic background cleanup. Default: 60_000. */
  cleanupIntervalMs?: number;
}

/** Function called when a lease expires. */
export type OnExpiryCallback = (lease: Lease) => void;

// ---------------------------------------------------------------------------
// Storage Adapter interface
// ---------------------------------------------------------------------------

/**
 * Abstract storage adapter. Implement this to back leases with Redis, SQLite,
 * Postgres, etc. The default InMemoryAdapter is suitable for single-process
 * use-cases and testing.
 */
export interface LeaseStorageAdapter {
  /** Attempt to store a new lease. Returns `true` on success, `false` if key is already held. */
  setIfAbsent(lease: Lease): Promise<boolean>;
  /** Retrieve the lease for a key, or `null`. */
  get(key: LockKey): Promise<Lease | null>;
  /** Remove a lease by key + owner. Returns `true` if removed. */
  remove(key: LockKey, owner: OwnerId): Promise<boolean>;
  /** Renew (extend) an existing lease's expiry. Returns the updated lease, or `null` if not held. */
  renew(key: LockKey, owner: OwnerId, ttlMs: number): Promise<Lease | null>;
  /** Return all leases currently tracked by the adapter. */
  listAll(): Promise<Lease[]>;
  /** Return all active (non-expired) leases held by `owner`. */
  listByOwner(owner: OwnerId): Promise<Lease[]>;
  /** Remove all leases that have expired. Returns count removed. */
  sweepExpired(): Promise<number>;
  /** Release all leases for a given owner. Returns keys released. */
  releaseByOwner(owner: OwnerId): Promise<LockKey[]>;
}

// ---------------------------------------------------------------------------
// In-Memory Adapter (default)
// ---------------------------------------------------------------------------

export class InMemoryLeaseAdapter implements LeaseStorageAdapter {
  private store = new Map<LockKey, Lease>();

  async setIfAbsent(lease: Lease): Promise<boolean> {
    const existing = this.store.get(lease.key);
    if (existing && existing.status === LeaseStatus.Active && existing.expiresAt > Date.now()) {
      return false;
    }
    this.store.set(lease.key, { ...lease });
    return true;
  }

  async get(key: LockKey): Promise<Lease | null> {
    const lease = this.store.get(key) ?? null;
    if (lease) {
      // Reflect current status
      if (lease.status === LeaseStatus.Active && lease.expiresAt <= Date.now()) {
        lease.status = LeaseStatus.Expired;
      }
    }
    return lease ? { ...lease } : null;
  }

  async remove(key: LockKey, owner: OwnerId): Promise<boolean> {
    const lease = this.store.get(key);
    if (!lease || lease.owner !== owner) return false;
    lease.status = LeaseStatus.Released;
    this.store.delete(key);
    return true;
  }

  async renew(key: LockKey, owner: OwnerId, ttlMs: number): Promise<Lease | null> {
    const lease = this.store.get(key);
    if (!lease || lease.owner !== owner || lease.status !== LeaseStatus.Active) return null;
    lease.expiresAt = Date.now() + ttlMs;
    return { ...lease };
  }

  async listAll(): Promise<Lease[]> {
    const now = Date.now();
    return Array.from(this.store.values()).map((l) => {
      const copy = { ...l };
      if (copy.status === LeaseStatus.Active && copy.expiresAt <= now) {
        copy.status = LeaseStatus.Expired;
      }
      return copy;
    });
  }

  async listByOwner(owner: OwnerId): Promise<Lease[]> {
    const now = Date.now();
    return Array.from(this.store.values())
      .filter((l) => l.owner === owner && l.status === LeaseStatus.Active && l.expiresAt > now)
      .map((l) => ({ ...l }));
  }

  async sweepExpired(): Promise<number> {
    const now = Date.now();
    let count = 0;
    for (const [key, lease] of this.store.entries()) {
      if (lease.status === LeaseStatus.Active && lease.expiresAt <= now) {
        lease.status = LeaseStatus.Expired;
        this.store.delete(key);
        count++;
      }
    }
    return count;
  }

  async releaseByOwner(owner: OwnerId): Promise<LockKey[]> {
    const keys: LockKey[] = [];
    for (const [key, lease] of this.store.entries()) {
      if (lease.owner === owner) {
        lease.status = LeaseStatus.Released;
        this.store.delete(key);
        keys.push(key);
      }
    }
    return keys;
  }
}

// ---------------------------------------------------------------------------
// LeaseHandle — ergonomic handle returned on acquire
// ---------------------------------------------------------------------------

export class LeaseHandle {
  private released = false;
  private renewalTimer: ReturnType<typeof setInterval> | null = null;

  constructor(
    public readonly lease: Lease,
    private readonly manager: LeaseLockManager,
  ) {}

  /** Whether this handle's lease is still considered locally active. */
  get isHeld(): boolean {
    return !this.released && this.lease.status === LeaseStatus.Active;
  }

  /** Remaining TTL in ms (may be negative if expired). */
  get remainingTtlMs(): number {
    return this.lease.expiresAt - Date.now();
  }

  /** Release the lease. No-op if already released. */
  async release(): Promise<boolean> {
    if (this.released) return false;
    this.stopRenewal();
    const ok = await this.manager.release(this.lease.key, this.lease.owner);
    if (ok) this.released = true;
    return ok;
  }

  /** Manually renew the lease for another `ttlMs`. Returns updated lease or null. */
  async renew(ttlMs?: number): Promise<Lease | null> {
    if (this.released) return null;
    const updated = await this.manager.renew(this.lease.key, this.lease.owner, ttlMs);
    if (updated) {
      (this.lease as Mutable<Lease>).expiresAt = updated.expiresAt;
    }
    return updated;
  }

  /**
   * Start an automatic renewal heartbeat. Call `stopRenewal()` or `release()`
   * to cancel. Renewal happens at `intervalMs` (default: ttl / 3).
   */
  startRenewal(intervalMs?: number): void {
    this.stopRenewal();
    const interval = intervalMs ?? Math.max(100, this.remainingTtlMs / 3);
    this.renewalTimer = setInterval(async () => {
      if (this.released) {
        this.stopRenewal();
        return;
      }
      await this.renew();
    }, interval);
  }

  /** Stop the automatic renewal heartbeat. */
  stopRenewal(): void {
    if (this.renewalTimer) {
      clearInterval(this.renewalTimer);
      this.renewalTimer = null;
    }
  }
}

// ---------------------------------------------------------------------------
// LeaseLockManager
// ---------------------------------------------------------------------------

/** Mutable helper type for updating internal lease state. */
type Mutable<T> = { -readonly [P in keyof T]: T[P] };

export class LeaseLockManager {
  private readonly defaultTtlMs: number;
  private readonly autoCleanup: boolean;
  private readonly cleanupIntervalMs: number;
  private cleanupTimer: ReturnType<typeof setInterval> | null = null;
  private readonly expiryCallbacks: OnExpiryCallback[] = [];

  constructor(
    private readonly adapter: LeaseStorageAdapter = new InMemoryLeaseAdapter(),
    opts: LeaseLockOptions = {},
  ) {
    this.defaultTtlMs = opts.defaultTtlMs ?? 30_000;
    this.autoCleanup = opts.autoCleanup ?? true;
    this.cleanupIntervalMs = opts.cleanupIntervalMs ?? 60_000;

    if (this.autoCleanup) {
      this.startBackgroundCleanup();
    }
  }

  // ---- Acquire / Release ------------------------------------------------

  /**
   * Acquire a lease on `key` for `owner`. Returns a `LeaseHandle` on success,
   * or `null` if the key is already locked and `waitMs` elapsed.
   */
  async acquire(key: LockKey, owner: OwnerId, opts: AcquireOptions = {}): Promise<LeaseHandle | null> {
    const ttlMs = opts.ttlMs ?? this.defaultTtlMs;
    const waitMs = opts.waitMs ?? 0;
    const pollIntervalMs = opts.pollIntervalMs ?? 100;

    const deadline = Date.now() + waitMs;

    // eslint-disable-next-line no-constant-condition
    while (true) {
      const now = Date.now();
      const lease: Lease = {
        key,
        owner,
        acquiredAt: now,
        expiresAt: now + ttlMs,
        status: LeaseStatus.Active,
      };

      const ok = await this.adapter.setIfAbsent(lease);
      if (ok) {
        return new LeaseHandle(lease, this);
      }

      if (Date.now() >= deadline) return null;
      await sleep(Math.min(pollIntervalMs, deadline - Date.now()));
    }
  }

  /** Release a lease. Returns `true` if successfully released. */
  async release(key: LockKey, owner: OwnerId): Promise<boolean> {
    return this.adapter.remove(key, owner);
  }

  /** Renew a lease's TTL. Returns updated lease or `null`. */
  async renew(key: LockKey, owner: OwnerId, ttlMs?: number): Promise<Lease | null> {
    return this.adapter.renew(key, owner, ttlMs ?? this.defaultTtlMs);
  }

  // ---- Query ------------------------------------------------------------

  /** Get the current lease for a key (or null). */
  async getLease(key: LockKey): Promise<Lease | null> {
    return this.adapter.get(key);
  }

  /** Check if a key is currently locked (active + not expired). */
  async isLocked(key: LockKey): Promise<boolean> {
    const lease = await this.adapter.get(key);
    return lease !== null && lease.status === LeaseStatus.Active && lease.expiresAt > Date.now();
  }

  /** List all active leases held by `owner`. */
  async leasesByOwner(owner: OwnerId): Promise<Lease[]> {
    return this.adapter.listByOwner(owner);
  }

  /** List all leases (active and expired). */
  async listAll(): Promise<Lease[]> {
    return this.adapter.listAll();
  }

  // ---- Deadlock Detection -----------------------------------------------

  /**
   * Simple deadlock detection based on wait-for graph.
   *
   * Pass in a mapping of owners → keys they are *waiting* to acquire.
   * Returns `DeadlockInfo[]` for any cycles found.
   *
   * Example:
   * ```ts
   * const deadlocks = await manager.detectDeadlocks({
   *   'worker-A': ['resource-X'],
   *   'worker-B': ['resource-Y'],
   * });
   * ```
   */
  async detectDeadlocks(waitMap: Map<OwnerId, LockKey[]>): Promise<DeadlockInfo[]> {
    // Build current lock ownership map: key → owner
    const allLeases = await this.adapter.listAll();
    const lockOwner = new Map<LockKey, OwnerId>();
    for (const l of allLeases) {
      if (l.status === LeaseStatus.Active && l.expiresAt > Date.now()) {
        lockOwner.set(l.key, l.owner);
      }
    }

    // Build wait-for graph: owner → set of owners it's waiting on
    const waitFor = new Map<OwnerId, Set<OwnerId>>();
    const waitForKeys = new Map<OwnerId, LockKey[]>();

    for (const [waiter, keys] of waitMap.entries()) {
      const waitingOn = new Set<OwnerId>();
      const waitingKeys: LockKey[] = [];
      for (const key of keys) {
        const holder = lockOwner.get(key);
        if (holder && holder !== waiter) {
          waitingOn.add(holder);
          waitingKeys.push(key);
        }
      }
      if (waitingOn.size > 0) {
        waitFor.set(waiter, waitingOn);
        waitForKeys.set(waiter, waitingKeys);
      }
    }

    // DFS cycle detection
    const cycles: DeadlockInfo[] = [];
    const visited = new Set<OwnerId>();
    const stack = new Set<OwnerId>();

    const dfs = (node: OwnerId, path: OwnerId[], pathKeys: LockKey[]): void => {
      if (stack.has(node)) {
        // Found a cycle — extract it
        const cycleStart = path.indexOf(node);
        if (cycleStart === -1) return;
        const cycle = [...path.slice(cycleStart), node];
        const keys = [...pathKeys.slice(cycleStart)];
        cycles.push({ cycle, keys });
        return;
      }
      if (visited.has(node)) return;

      visited.add(node);
      stack.add(node);

      const targets = waitFor.get(node);
      if (targets) {
        for (const target of targets) {
          const targetKeys = waitForKeys.get(target) ?? [];
          dfs(target, [...path, node], [...pathKeys, ...targetKeys.slice(0, 1)]);
        }
      }

      stack.delete(node);
    };

    for (const owner of waitFor.keys()) {
      if (!visited.has(owner)) {
        dfs(owner, [], []);
      }
    }

    return cycles;
  }

  // ---- Cleanup & Lifecycle ----------------------------------------------

  /** Register a callback invoked when a lease expires during cleanup. */
  onExpiry(cb: OnExpiryCallback): void {
    this.expiryCallbacks.push(cb);
  }

  /** Manually trigger a sweep of expired leases. */
  async cleanup(): Promise<number> {
    const all = await this.adapter.listAll();
    const now = Date.now();
    const expiredLeases: Lease[] = [];
    for (const lease of all) {
      // A lease is considered expired if its TTL has elapsed, regardless of
      // whether the adapter already flipped its status field. This avoids
      // false-negatives when adapters eagerly mark status in listAll/get.
      if (lease.expiresAt <= now && lease.status !== LeaseStatus.Released) {
        expiredLeases.push({ ...lease, status: LeaseStatus.Expired });
      }
    }
    // Fire callbacks before sweeping so adapters that delete on sweep
    // don't race with our notification.
    for (const expired of expiredLeases) {
      for (const cb of this.expiryCallbacks) {
        cb(expired);
      }
    }
    const swept = await this.adapter.sweepExpired();
    return expiredLeases.length + (swept > expiredLeases.length ? swept - expiredLeases.length : 0);
  }

  /** Release all leases held by a given owner. */
  async releaseAllByOwner(owner: OwnerId): Promise<LockKey[]> {
    return this.adapter.releaseByOwner(owner);
  }

  /** Stop background cleanup. Call on shutdown. */
  destroy(): void {
    if (this.cleanupTimer) {
      clearInterval(this.cleanupTimer);
      this.cleanupTimer = null;
    }
  }

  // ---- Private ----------------------------------------------------------

  private startBackgroundCleanup(): void {
    this.cleanupTimer = setInterval(async () => {
      await this.cleanup();
    }, this.cleanupIntervalMs);
  }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));
}
