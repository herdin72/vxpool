import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { connect } from "virtax";
import { control } from "virtax/testing";
import { SandboxPool, PoolExhausted, LeaseNotFound } from "../src/pool.js";
import { createPoolServer } from "../src/server.js";

// The fake control plane answers at the wire, so these tests exercise the
// real SDK client end to end — only the cluster is fake.
let fake, client;

before(async () => {
  fake = await control({
    exec: (e) => ({ output: `ran:${e.command.join(" ")}\n`, code: 0 }),
  });
  client = await connect({ endpoint: "https://api.example.com", apiKey: "test" });
});

after(async () => {
  await client.close();
  await fake.close();
});

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test("pool warms, leases instantly, execs, releases and refills", async () => {
  const pool = new SandboxPool({
    client, image: "docker.io/library/alpine:3.20", size: 2, name: "t1",
  });
  await pool.start();
  assert.equal(pool.warm.length, 2);

  const t0 = Date.now();
  const lease = await pool.lease({ tenant: "agent-1" });
  assert.ok(Date.now() - t0 < 100, "warm lease should be near-instant");

  const ran = await pool.exec(lease.id, ["echo", "hello"]);
  assert.equal(ran.code, 0);
  assert.match(ran.output, /ran:echo hello/);

  await pool.release(lease.id);
  await sleep(300);
  assert.equal(pool.warm.length, 2, "pool refills after release");
  assert.equal(pool.status().stats.leasesGranted, 1);
  await pool.close();
});

test("a used machine is destroyed, never re-leased", async () => {
  const pool = new SandboxPool({
    client, image: "docker.io/library/alpine:3.20", size: 1, name: "t2",
  });
  await pool.start();
  const a = await pool.lease({ tenant: "first" });
  await pool.release(a.id);
  await sleep(300);
  const b = await pool.lease({ tenant: "second" });
  assert.notEqual(a.machine.id, b.machine.id);
  await pool.close();
});

test("lease TTL reaps and destroys the machine", async () => {
  const pool = new SandboxPool({
    client, image: "docker.io/library/alpine:3.20", size: 1, name: "t3",
    leaseTtlMs: 300,
  });
  await pool.start();
  const lease = await pool.lease({ tenant: "slow" });
  await sleep(1600); // reaper ticks every 1s
  assert.equal(pool.leases.size, 0);
  assert.equal(pool.status().stats.leasesExpired, 1);
  await assert.rejects(() => pool.exec(lease.id, ["true"]), LeaseNotFound);
  await pool.close();
});

test("exhausted pool waits, then throws PoolExhausted", async () => {
  const pool = new SandboxPool({
    client, image: "docker.io/library/alpine:3.20", size: 1, name: "t4",
    maxConcurrentCreates: 1,
  });
  await pool.start();
  const held = await pool.lease({ tenant: "holder" });
  // Refill will land another machine quickly on the fake; ask with no wait
  // after draining warm to observe exhaustion deterministically.
  pool.warm.length = 0;
  await assert.rejects(
    () => pool.lease({ tenant: "late", waitMs: 0 }),
    PoolExhausted,
  );
  await pool.release(held.id);
  await pool.close();
});

test("restart adopts warm machines instead of leaking them", async () => {
  const first = new SandboxPool({
    client, image: "docker.io/library/alpine:3.20", size: 2, name: "t5",
  });
  await first.start();
  const ids = first.warm.map((m) => m.id).sort();
  // Simulate a crash: stop timers without destroying machines.
  first.closed = true;
  clearInterval(first._reaper);

  const second = new SandboxPool({
    client, image: "docker.io/library/alpine:3.20", size: 2, name: "t5",
  });
  await second.start();
  assert.deepEqual(second.warm.map((m) => m.id).sort(), ids);
  assert.equal(second.status().stats.adopted, 2);
  await second.close();
});

test("HTTP API: lease, exec, renew, release, metrics", async () => {
  const pool = new SandboxPool({
    client, image: "docker.io/library/alpine:3.20", size: 1, name: "t6",
  });
  await pool.start();
  const server = createPoolServer(pool, { token: "secret" });
  await new Promise((r) => server.listen(0, r));
  const base = `http://127.0.0.1:${server.address().port}`;
  const auth = { authorization: "Bearer secret", "content-type": "application/json" };

  let res = await fetch(`${base}/lease`, { method: "POST", body: "{}" });
  assert.equal(res.status, 401);

  res = await fetch(`${base}/lease`, {
    method: "POST", headers: auth, body: JSON.stringify({ tenant: "ci" }),
  });
  assert.equal(res.status, 201);
  const { leaseId, machineId } = await res.json();
  assert.ok(leaseId && machineId);

  res = await fetch(`${base}/lease/${leaseId}/exec`, {
    method: "POST", headers: auth,
    body: JSON.stringify({ command: ["uname", "-a"] }),
  });
  assert.equal(res.status, 200);
  assert.match((await res.json()).output, /ran:uname -a/);

  res = await fetch(`${base}/lease/${leaseId}/renew`, {
    method: "POST", headers: auth, body: JSON.stringify({ ttlSeconds: 60 }),
  });
  assert.equal(res.status, 200);

  res = await fetch(`${base}/metrics`);
  assert.match(await res.text(), /vxpool_leases_granted_total/);

  res = await fetch(`${base}/lease/${leaseId}`, { method: "DELETE", headers: auth });
  assert.equal(res.status, 200);

  server.close();
  await pool.close();
});
