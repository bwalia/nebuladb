/** The few NebulaDB calls this app makes. The browser never talks to NebulaDB. */
export interface Hit {
  id: string;
  text: string;
  meta: Record<string, unknown>;
}

export class Nebula {
  private url: string;
  private key: string;
  constructor(url: string, key = "") {
    this.url = url.replace(/\/$/, "");
    this.key = key;
  }

  private async call(method: string, path: string, body?: unknown, ms = 20_000): Promise<any> {
    const r = await fetch(`${this.url}${path}`, {
      method,
      headers: { ...(body ? { "content-type": "application/json" } : {}), ...(this.key ? { authorization: `Bearer ${this.key}` } : {}) },
      body: body ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(ms),
    });
    if (r.status === 404) return null;
    const text = await r.text();
    if (!r.ok) throw new Error(`NebulaDB ${method} ${path.split("/").slice(0, 5).join("/")}: ${r.status} ${text.slice(0, 200)}`);
    return text ? JSON.parse(text) : null;
  }

  healthy = async () => (await this.call("GET", "/healthz", undefined, 3000))?.status === "ok";
  put = (bucket: string, items: { id: string; text: string; metadata: Record<string, unknown> }[]) => this.call("POST", `/api/v1/bucket/${bucket}/docs/bulk`, { items });
  get = async (bucket: string, id: string): Promise<Hit | null> => {
    const d = await this.call("GET", `/api/v1/bucket/${bucket}/doc/${encodeURIComponent(id)}`);
    return d && { id, text: d.text, meta: d.metadata ?? {} };
  };
  remove = (bucket: string, id: string) => this.call("DELETE", `/api/v1/bucket/${bucket}/doc/${encodeURIComponent(id)}`);
  query = async (sql: string): Promise<Hit[]> =>
    ((await this.call("POST", "/api/v1/query", { sql }))?.rows ?? []).map((r: any) => ({ id: r.id, text: String(r.fields?.text ?? ""), meta: r.fields?.metadata ?? {} }));
}
