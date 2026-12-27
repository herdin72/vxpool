# vxpool — pre-warmed sandbox pool for Virtax

Virtax starts machines from a template fast. But for AI agents and CI jobs
that arrive in bursts, even a fast boot is latency the caller feels, and a
cold image pull is worse. **vxpool keeps N machines already running** and
hands them out under a lease, so acquiring a sandbox is a memory lookup, not
a boot.

```
POST /lease            -> { leaseId, machineId, expiresAt }   (warm: ~ms)
POST /lease/:id/exec   -> { code, output, errors }
POST /lease/:id/renew  -> { leaseId, expiresAt }
DELETE /lease/:id      -> machine destroyed, pool refills itself
GET /status  /metrics  /healthz
```

## Design

- **Warm means usable.** A machine only enters the pool after it reaches
  `running` *and* answers a health-check `exec`. `phase=running` says the VM
  runs, not that the guest is ready.
- **A used sandbox is never recycled.** Release and TTL expiry destroy the
  machine and its boot disk; the next tenant always gets a fresh one. That is
  the isolation property agent/CI sandboxes exist for.
- **Leases have a TTL and a hard cap.** A tenant that dies cannot hold a
  machine forever; the reaper destroys expired leases every second.
- **Refill is bounded and patient.** At most `maxConcurrentCreates` creates
  in flight; a whole failed batch backs off exponentially (250 ms → 30 s)
  instead of hammering a sick cluster, but never gives up.
- **Restart adopts, never leaks.** Warm machines carry labels
  `{app:"vxpool", pool:<name>}`. A restarted vxpool adopts running machines
  with its labels and destroys surplus/half-born ones.
- **One boot disk per machine.** Each warm machine gets its own disk from the
  OCI image (an image disk attached to one machine cannot boot another) —
  found by testing against the fake control plane, which enforces it.
- **Metrics built in.** Prometheus text at `/metrics`: warm/leased gauges,
  leases granted/expired, creates, create failures, average lease wait.

The pool is also a library (`import { SandboxPool } from "vxpool"`); the HTTP
server is a thin front door over it. The only dependency is the official
`virtax` TypeScript SDK.

## Run it

Against a real cluster (needs a Virtax server: Linux, KVM, kernel ≥ 6.17 —
see [docs.virtax.dev](https://docs.virtax.dev/setup/one-server)):

```sh
npm install
VIRTAX_API=https://api.example.com VIRTAX_API_KEY=... \
VXPOOL_IMAGE=docker.io/library/alpine:3.20 VXPOOL_SIZE=3 \
VXPOOL_TOKEN=secret npm start

curl -X POST localhost:8080/lease -H 'authorization: Bearer secret' \
  -H 'content-type: application/json' -d '{"tenant":"agent-1"}'
```

Config via environment: `VXPOOL_IMAGE`, `VXPOOL_SIZE`, `VXPOOL_NAME`,
`VXPOOL_CPUS`, `VXPOOL_MEMORY_GIB`, `VXPOOL_LEASE_TTL_SECONDS`,
`VXPOOL_TOKEN`, `PORT`.

## Try it with no server

The SDK ships a fake control plane (`virtax/testing`) that answers at the
wire, so the demo and the test suite exercise the real client end to end:

```sh
npm run demo   # leases 3 sandboxes in a burst, execs, releases, refills
npm test       # 6 tests: warm/lease/refill, no-recycle, TTL reaper,
               # exhaustion, restart adoption, HTTP API + auth + metrics
```

## Honest status

Built during the Virtax Holiday Hackathon (21 Dec 2026 – 2 Jan 2027).
Everything above is implemented and tested against the fake control plane.
It has **not yet been run against a real Virtax cluster**: the build machine
has no KVM (`/dev/kvm` absent), and renting a bare-metal/nested-virt server
was out of scope. The code path is identical either way — `connect()` reads
`VIRTAX_API`/`VIRTAX_API_KEY` exactly as `vx` does — but the first real-cluster
run may still surface timing behaviour the fake does not model (image pull
latency, `until(running)` duration, health-exec readiness).

Next steps on a real cluster: measure cold vs warm lease latency, add
point-based warm starts (capture a point of a booted machine and fork warm
machines from it), and per-tenant quotas.

## License

MIT
