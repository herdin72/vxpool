// Demo: lease three sandboxes in a burst, exec in each, release them.
// Runs against a real cluster when VIRTAX_API is set, otherwise against the
// SDK's fake control plane so anyone can try it with no server at all.
import { connect } from "virtax";
import { SandboxPool } from "../src/pool.js";
import { createPoolServer } from "../src/server.js";

let fake = null;
if (!process.env.VIRTAX_API) {
  const { control } = await import("virtax/testing");
  fake = await control({
    exec: (e) => ({ output: `$ ${e.command.join(" ")}\nhello from inside the sandbox\n`, code: 0 }),
  });
  process.env.VIRTAX_API = "https://api.example.com";
  process.env.VIRTAX_API_KEY = "demo";
  console.log("(no VIRTAX_API set: using the fake control plane)");
}

const client = await connect();
const pool = new SandboxPool({
  client,
  image: process.env.VXPOOL_IMAGE ?? "docker.io/library/alpine:3.20",
  size: 3,
  name: "demo",
  log: (m) => console.log(`[vxpool] ${m}`),
});

console.log("warming pool of 3...");
await pool.start();
console.log(`warm: ${pool.warm.length} machines ready`);

const server = createPoolServer(pool);
await new Promise((r) => server.listen(0, r));
const base = `http://127.0.0.1:${server.address().port}`;

for (const tenant of ["agent-a", "agent-b", "agent-c"]) {
  const t0 = Date.now();
  const res = await fetch(`${base}/lease`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ tenant }),
  });
  const { leaseId, machineId } = await res.json();
  console.log(`${tenant}: leased ${machineId} in ${Date.now() - t0} ms`);

  const execRes = await fetch(`${base}/lease/${leaseId}/exec`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ command: ["echo", `hi from ${tenant}`] }),
  });
  const ran = await execRes.json();
  process.stdout.write(ran.output);

  await fetch(`${base}/lease/${leaseId}`, { method: "DELETE" });
  console.log(`${tenant}: released (machine destroyed, pool refilling)`);
}

await new Promise((r) => setTimeout(r, 500));
console.log("status:", JSON.stringify(pool.status(), null, 2));
console.log("metrics:\n" + pool.metrics());

server.close();
await pool.close();
await client.close();
await fake?.close();
