#!/usr/bin/env node
// vxpool serve — run the pool against a real Virtax cluster.
//   VIRTAX_API=https://api.example.com VIRTAX_API_KEY=... \
//   VXPOOL_IMAGE=docker.io/library/alpine:3.20 VXPOOL_SIZE=3 vxpool serve
import { connect } from "virtax";
import { SandboxPool } from "./pool.js";
import { createPoolServer } from "./server.js";

const cmd = process.argv[2] ?? "serve";
if (cmd !== "serve") {
  console.error("usage: vxpool serve");
  process.exit(2);
}

const client = await connect(); // VIRTAX_API / VIRTAX_API_KEY, as vx reads them
const pool = new SandboxPool({
  client,
  image: process.env.VXPOOL_IMAGE ?? "docker.io/library/alpine:3.20",
  size: Number(process.env.VXPOOL_SIZE ?? 3),
  name: process.env.VXPOOL_NAME ?? "default",
  cpus: Number(process.env.VXPOOL_CPUS ?? 1),
  memoryGiB: Number(process.env.VXPOOL_MEMORY_GIB ?? 1),
  leaseTtlMs: Number(process.env.VXPOOL_LEASE_TTL_SECONDS ?? 600) * 1000,
  log: (m) => console.log(`[vxpool] ${m}`),
});

await pool.start();
const port = Number(process.env.PORT ?? 8080);
const server = createPoolServer(pool, { token: process.env.VXPOOL_TOKEN });
server.listen(port, () => {
  console.log(`[vxpool] ${pool.warm.length} warm machines, listening on :${port}`);
});

for (const sig of ["SIGINT", "SIGTERM"]) {
  process.on(sig, async () => {
    console.log(`[vxpool] ${sig}, draining pool`);
    server.close();
    await pool.close();
    await client.close();
    process.exit(0);
  });
}
