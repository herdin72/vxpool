// vxpool — a pre-warmed sandbox pool on top of the Virtax SDK.
//
// Virtax can start a machine from a template fast, but "fast" still includes
// pulling/booting. For AI agents and CI jobs that arrive in bursts, the win is
// having machines already running before the request lands. vxpool keeps N
// machines warm, hands them out under a lease with a TTL, destroys a machine
// when its lease ends (a used sandbox is never handed to the next tenant),
// and refills the pool in the background with bounded concurrency and
// exponential backoff.
//
// Machines are tagged with labels {app:"vxpool", pool:<name>} so a restarted
// vxpool can adopt the warm machines a previous process left behind instead
// of leaking them.

import { randomUUID } from "node:crypto";

const GiB = 1024 ** 3;

export class PoolExhausted extends Error {
  constructor(message = "no warm machine available") {
    super(message);
    this.name = "PoolExhausted";
    this.code = "pool-exhausted";
  }
}

export class LeaseNotFound extends Error {
  constructor(id) {
    super(`no such lease: ${id}`);
    this.name = "LeaseNotFound";
    this.code = "lease-not-found";
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export class SandboxPool {
  /**
   * @param {object} opts
   * @param {object} opts.client   a connected virtax SDK client
   * @param {string} opts.image    OCI reference the warm machines boot from
   * @param {number} [opts.size]   warm machines to keep ready (default 3)
   * @param {string} [opts.name]   pool name, used in labels/machine names
   * @param {number} [opts.cpus]   processors per machine (default 1)
   * @param {number} [opts.memoryGiB] memory per machine (default 1)
   * @param {string[]} [opts.command] command the warm machine idles on
   * @param {number} [opts.leaseTtlMs] default lease TTL (default 10 min)
   * @param {number} [opts.maxLeaseTtlMs] hard cap on a lease (default 1 h)
   * @param {number} [opts.maxConcurrentCreates] refill concurrency (default 2)
   * @param {string[]} [opts.healthCommand] exec'd before a machine is warm
   * @param {(msg:string)=>void} [opts.log]
   */
  constructor(opts) {
    if (!opts?.client) throw new Error("vxpool: client is required");
    if (!opts?.image) throw new Error("vxpool: image is required");
    this.client = opts.client;
    this.image = opts.image;
    this.size = opts.size ?? 3;
    this.name = opts.name ?? "default";
    this.cpus = opts.cpus ?? 1;
    this.memory = (opts.memoryGiB ?? 1) * GiB;
    this.command = opts.command ?? ["sleep", "infinity"];
    this.leaseTtlMs = opts.leaseTtlMs ?? 10 * 60_000;
    this.maxLeaseTtlMs = opts.maxLeaseTtlMs ?? 60 * 60_000;
    this.maxConcurrentCreates = opts.maxConcurrentCreates ?? 2;
    this.healthCommand = opts.healthCommand ?? ["true"];
    this.log = opts.log ?? (() => {});

    this.warm = []; // machine objects, ready to lease
    this.leases = new Map(); // leaseId -> {id, machine, expiresAt, tenant}
    this.creating = 0;
    this.seq = 0;
    this.imageDisk = null;
    this.closed = false;
    this.waiters = []; // resolve fns waiting for a warm machine
    this.stats = {
      created: 0, destroyed: 0, leasesGranted: 0, leasesExpired: 0,
      leaseWaitMsTotal: 0, leaseWaitSamples: 0, createFailures: 0,
      healthFailures: 0, adopted: 0,
    };
    this._reaper = null;
    this._refillPromise = null;
  }

  labels() {
    return { app: "vxpool", pool: this.name };
  }

  /** Adopt warm machines from a previous process, then fill the pool. */
  async start() {
    const existing = await this.client.machine.list({ labels: this.labels() });
    for (const m of existing) {
      if (m.phase === "running" && this.warm.length < this.size) {
        this.warm.push(m);
        this.stats.adopted++;
        this.log(`adopted warm machine ${m.id}`);
      } else {
        // Surplus or not running: a previous process died mid-flight.
        // Destroy rather than leak or hand out a machine of unknown state.
        await this._destroy(m).catch(() => {});
      }
    }
    this._reaper = setInterval(() => this._reap().catch(() => {}), 1000);
    this._reaper.unref?.();
    await this._refill();
    return this;
  }

  async _createWarm() {
    // Every machine gets its own boot disk from the image: an image disk
    // already attached to one machine cannot boot another.
    const image = await this.client.image.oci(this.image);
    const name = `vxpool-${this.name}-${++this.seq}-${randomUUID().slice(0, 8)}`;
    const machine = await this.client.machine.create({
      name,
      labels: this.labels(),
      from: image,
      command: this.command,
      cpus: this.cpus,
      memory: this.memory,
    });
    await this.client.machine.until(machine, "running");
    // A machine is only warm once it answers an exec: phase=running says the
    // VM runs, not that the guest is usable.
    const ran = await this.client.machine.exec(machine, this.healthCommand);
    if (ran.code !== 0) {
      this.stats.healthFailures++;
      await this._destroy(machine).catch(() => {});
      throw new Error(`health check failed on ${machine.id} (exit ${ran.code})`);
    }
    this.stats.created++;
    return machine;
  }

  /** Keep creating until warm + creating + leased reaches the target. */
  _refill() {
    if (this._refillPromise) return this._refillPromise;
    this._refillPromise = (async () => {
      let backoffMs = 250;
      while (!this.closed) {
        const have = this.warm.length + this.creating;
        const want = this.size - have;
        if (want <= 0) break;
        const batch = Math.min(want, this.maxConcurrentCreates);
        this.creating += batch;
        const results = await Promise.allSettled(
          Array.from({ length: batch }, () => this._createWarm()),
        );
        this.creating -= batch;
        let failures = 0;
        for (const r of results) {
          if (r.status === "fulfilled") {
            if (this.closed) { await this._destroy(r.value).catch(() => {}); continue; }
            this.warm.push(r.value);
            this._wakeWaiter();
          } else {
            failures++;
            this.stats.createFailures++;
            this.log(`create failed: ${r.reason?.message ?? r.reason}`);
          }
        }
        if (failures === batch) {
          // Whole batch failed: the cluster is probably unhappy. Back off
          // instead of hammering it, but keep trying — the pool must heal.
          await sleep(backoffMs);
          backoffMs = Math.min(backoffMs * 2, 30_000);
        } else {
          backoffMs = 250;
        }
      }
    })().finally(() => { this._refillPromise = null; });
    return this._refillPromise;
  }

  _wakeWaiter() {
    const w = this.waiters.shift();
    if (w) w();
  }

  /**
   * Lease a warm machine. Resolves immediately when one is warm; otherwise
   * waits up to waitMs for the refill to land one, then throws PoolExhausted.
   */
  async lease({ tenant = "anonymous", ttlMs, waitMs = 30_000 } = {}) {
    const started = Date.now();
    const deadline = started + waitMs;
    for (;;) {
      const machine = this.warm.shift();
      if (machine) {
        const ttl = Math.min(ttlMs ?? this.leaseTtlMs, this.maxLeaseTtlMs);
        const lease = {
          id: randomUUID(),
          machine,
          tenant,
          grantedAt: Date.now(),
          expiresAt: Date.now() + ttl,
        };
        this.leases.set(lease.id, lease);
        this.stats.leasesGranted++;
        this.stats.leaseWaitMsTotal += Date.now() - started;
        this.stats.leaseWaitSamples++;
        this._refill(); // replace the one we just handed out
        return lease;
      }
      if (Date.now() >= deadline) throw new PoolExhausted();
      await Promise.race([
        new Promise((r) => this.waiters.push(r)),
        sleep(Math.max(0, deadline - Date.now())),
      ]);
    }
  }

  _getLease(id) {
    const lease = this.leases.get(id);
    if (!lease) throw new LeaseNotFound(id);
    if (Date.now() > lease.expiresAt) throw new LeaseNotFound(id);
    return lease;
  }

  /** Run a command inside a leased machine. */
  async exec(leaseId, command, options = {}) {
    const lease = this._getLease(leaseId);
    const ran = await this.client.machine.exec(lease.machine, command, options);
    return {
      code: ran.code ?? null,
      signal: ran.signal ?? null,
      output: new TextDecoder().decode(ran.output ?? new Uint8Array()),
      errors: new TextDecoder().decode(ran.errors ?? new Uint8Array()),
    };
  }

  /** Extend a lease, up to the hard cap from when it was granted. */
  renew(leaseId, ttlMs) {
    const lease = this._getLease(leaseId);
    const cap = lease.grantedAt + this.maxLeaseTtlMs;
    lease.expiresAt = Math.min(Date.now() + (ttlMs ?? this.leaseTtlMs), cap);
    return lease;
  }

  /** End a lease. The machine is destroyed, never recycled to a new tenant. */
  async release(leaseId) {
    const lease = this.leases.get(leaseId);
    if (!lease) throw new LeaseNotFound(leaseId);
    this.leases.delete(leaseId);
    await this._destroy(lease.machine);
    this._refill();
  }

  async _reap() {
    const now = Date.now();
    for (const lease of [...this.leases.values()]) {
      if (now > lease.expiresAt) {
        this.leases.delete(lease.id);
        this.stats.leasesExpired++;
        this.log(`lease ${lease.id} (${lease.tenant}) expired, destroying ${lease.machine.id}`);
        await this._destroy(lease.machine).catch(() => {});
        this._refill();
      }
    }
  }

  async _destroy(machine) {
    try {
      await this.client.machine.stop(machine, { force: true, wait: true });
    } catch { /* already stopped */ }
    await this.client.machine.remove(machine, { disks: "boot" });
    this.stats.destroyed++;
  }

  status() {
    return {
      pool: this.name,
      image: this.image,
      target: this.size,
      warm: this.warm.length,
      creating: this.creating,
      leased: this.leases.size,
      leases: [...this.leases.values()].map((l) => ({
        id: l.id, tenant: l.tenant, machine: l.machine.id,
        expiresAt: new Date(l.expiresAt).toISOString(),
      })),
      stats: {
        ...this.stats,
        leaseWaitMsAvg: this.stats.leaseWaitSamples
          ? Math.round(this.stats.leaseWaitMsTotal / this.stats.leaseWaitSamples)
          : 0,
      },
    };
  }

  /** Prometheus text exposition. */
  metrics() {
    const s = this.status();
    const lines = [
      "# HELP vxpool_warm_machines Machines ready to lease",
      "# TYPE vxpool_warm_machines gauge",
      `vxpool_warm_machines{pool="${this.name}"} ${s.warm}`,
      "# HELP vxpool_leased_machines Machines currently leased",
      "# TYPE vxpool_leased_machines gauge",
      `vxpool_leased_machines{pool="${this.name}"} ${s.leased}`,
      "# HELP vxpool_leases_granted_total Leases granted",
      "# TYPE vxpool_leases_granted_total counter",
      `vxpool_leases_granted_total{pool="${this.name}"} ${s.stats.leasesGranted}`,
      "# HELP vxpool_leases_expired_total Leases reaped at TTL",
      "# TYPE vxpool_leases_expired_total counter",
      `vxpool_leases_expired_total{pool="${this.name}"} ${s.stats.leasesExpired}`,
      "# HELP vxpool_machines_created_total Warm machines created",
      "# TYPE vxpool_machines_created_total counter",
      `vxpool_machines_created_total{pool="${this.name}"} ${s.stats.created}`,
      "# HELP vxpool_create_failures_total Failed warm-machine creates",
      "# TYPE vxpool_create_failures_total counter",
      `vxpool_create_failures_total{pool="${this.name}"} ${s.stats.createFailures}`,
      "# HELP vxpool_lease_wait_ms_avg Average lease wait in ms",
      "# TYPE vxpool_lease_wait_ms_avg gauge",
      `vxpool_lease_wait_ms_avg{pool="${this.name}"} ${s.stats.leaseWaitMsAvg}`,
    ];
    return lines.join("\n") + "\n";
  }

  /** Stop reaping/refilling and destroy warm + leased machines. */
  async close() {
    this.closed = true;
    if (this._reaper) clearInterval(this._reaper);
    const machines = [...this.warm, ...[...this.leases.values()].map((l) => l.machine)];
    this.warm = [];
    this.leases.clear();
    await Promise.allSettled(machines.map((m) => this._destroy(m)));
  }
}
