// Optional public exposure for the daemon via anomalyco/opentunnel.
// Only used when --expose is passed or AGENTS_EXPOSE=1. Falls back cleanly
// to the local URL when opentunnel is not installed or fails.

export interface Exposed {
  /** Base URL others should use (public opentunnel URL or local URL). */
  url: string;
  exposed: boolean;
  stop: () => Promise<void> | void;
}

function findOpentunnel(): string | null {
  const extra = ["~/.bun/bin", "~/.local/bin", "~/.cargo/bin"]
    .map((p) => p.replace("~", process.env.HOME ?? ""))
    .join(":");
  try {
    const found = (Bun as any).which?.("opentunnel", {
      PATH: `${process.env.PATH ?? ""}:${extra}`,
    });
    if (found) return String(found);
  } catch {}
  return null;
}

function findRouteHost(bin: string, port: number): string | null {
  try {
    const out = new TextDecoder().decode(Bun.spawnSync([bin, "route", "list"]).stdout);
    for (const line of out.split("\n")) {
      const m = line.match(/^(\S+)\s+(?:→|->)\s+(?:127\.0\.0\.1|localhost):(\d+)\s*$/);
      if (m && Number(m[2]) === port) return m[1];
    }
  } catch {}
  return null;
}

/**
 * Expose `port` publicly via `opentunnel` when requested.
 * Reuses an existing route for `port` or adds one with `opentunnel route add <port>`.
 */
export async function maybeExpose(
  port: number,
  opts: { expose?: boolean; host?: string } = {},
): Promise<Exposed> {
  const want = opts.expose ?? process.env.AGENTS_EXPOSE === "1";
  const host = opts.host ?? "127.0.0.1";
  const local = `http://${host}:${port}`;
  if (!want) return { url: local, exposed: false, stop: () => {} };

  const explicit = (process.env.AGENTS_PUBLIC_URL ?? "").trim().replace(/\/+$/, "");
  if (explicit) return { url: explicit, exposed: true, stop: () => {} };

  const bin = findOpentunnel();
  if (!bin) {
    console.error("[agents] --expose requested but opentunnel not found (https://github.com/anomalyco/opentunnel); using local URL");
    return { url: local, exposed: false, stop: () => {} };
  }

  let routeHost = findRouteHost(bin, port);
  if (!routeHost) {
    try {
      const r = Bun.spawnSync([bin, "route", "add", String(port)]);
      if (r.exitCode === 0) {
        routeHost = findRouteHost(bin, port);
        if (!routeHost) {
          const text = new TextDecoder().decode(r.stdout) + "\n" + new TextDecoder().decode(r.stderr);
          const m = text.match(/([A-Za-z0-9-]+\.[A-Za-z0-9.-]+\.opentunnel\.xyz)/);
          if (m) routeHost = m[1];
        }
      }
    } catch {}
  }

  if (routeHost) {
    return { url: `https://${routeHost}`, exposed: true, stop: () => {} };
  }

  console.error("[agents] opentunnel route add failed; using local URL");
  return { url: local, exposed: false, stop: () => {} };
}
