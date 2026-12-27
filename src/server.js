// HTTP front door for vxpool: lease / exec / renew / release + metrics.
// No framework: node:http only, so the whole entry has one dependency (virtax).

import { createServer } from "node:http";
import { PoolExhausted, LeaseNotFound } from "./pool.js";

async function readJson(req) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > 1024 * 1024) throw new Error("body too large");
    chunks.push(chunk);
  }
  if (!chunks.length) return {};
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

function send(res, status, body, type = "application/json") {
  const text = type === "application/json" ? JSON.stringify(body) : body;
  res.writeHead(status, { "content-type": type });
  res.end(text);
}

export function createPoolServer(pool, { token } = {}) {
  return createServer(async (req, res) => {
    try {
      const url = new URL(req.url, "http://localhost");
      const path = url.pathname;

      if (path === "/healthz") return send(res, 200, { ok: true, warm: pool.warm.length });
      if (path === "/metrics") return send(res, 200, pool.metrics(), "text/plain; version=0.0.4");
      if (path === "/status") return send(res, 200, pool.status());

      if (token && req.headers.authorization !== `Bearer ${token}`) {
        return send(res, 401, { error: "unauthorized" });
      }

      if (req.method === "POST" && path === "/lease") {
        const body = await readJson(req);
        const lease = await pool.lease({
          tenant: body.tenant,
          ttlMs: body.ttlSeconds ? body.ttlSeconds * 1000 : undefined,
          waitMs: body.waitSeconds != null ? body.waitSeconds * 1000 : undefined,
        });
        return send(res, 201, {
          leaseId: lease.id,
          machineId: lease.machine.id,
          tenant: lease.tenant,
          expiresAt: new Date(lease.expiresAt).toISOString(),
        });
      }

      const m = path.match(/^\/lease\/([\w-]+)(\/exec|\/renew)?$/);
      if (m) {
        const [, id, action] = m;
        if (req.method === "DELETE" && !action) {
          await pool.release(id);
          return send(res, 200, { released: id });
        }
        if (req.method === "POST" && action === "/exec") {
          const body = await readJson(req);
          if (!Array.isArray(body.command) || !body.command.length) {
            return send(res, 400, { error: "command must be a non-empty array" });
          }
          const ran = await pool.exec(id, body.command, {
            cwd: body.cwd, env: body.env, user: body.user,
            timeout: body.timeoutSeconds,
          });
          return send(res, 200, ran);
        }
        if (req.method === "POST" && action === "/renew") {
          const body = await readJson(req);
          const lease = pool.renew(id, body.ttlSeconds ? body.ttlSeconds * 1000 : undefined);
          return send(res, 200, {
            leaseId: lease.id,
            expiresAt: new Date(lease.expiresAt).toISOString(),
          });
        }
      }

      return send(res, 404, { error: "not found" });
    } catch (err) {
      if (err instanceof PoolExhausted) return send(res, 503, { error: err.code });
      if (err instanceof LeaseNotFound) return send(res, 404, { error: err.code });
      return send(res, 500, { error: String(err?.message ?? err) });
    }
  });
}
