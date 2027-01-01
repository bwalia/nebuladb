/**
 * Visitors' workspaces, kept in the shared NebulaDB.
 *
 *   <prefix>_law        the law library, searched by everyone
 *   <prefix>_samples    the documents of the invented cases
 *   <prefix>_registry   which workspaces exist and when they were last used
 *   <prefix>_ws_<id>    one visitor: their cases, and the documents they added
 *
 * Nothing is written for a visitor until they change something, and a
 * workspace is deleted after a few days without use.
 */
import { LAW } from "../core/law.ts";
import { sampleWorkspace } from "../core/samples.ts";
import type { Case, CaseDoc, Workspace } from "../core/types.ts";
import type { Nebula } from "./nebula.ts";

const SEED = "family-law-ai-1";
const MAX_WORKSPACES = 500;

interface Entry {
  ws: Workspace;
  used: number;
  saved: boolean;
}
type Registry = Record<string, { used: number; docs: string[] }>;

const docText = (d: CaseDoc) => `${d.title}. ${d.text}`.trim();
const docKey = (c: string, d: string) => `${c}.${d}`;

export class Store {
  private db: Nebula;
  private ttl: number;
  private cache = new Map<string, Entry>();
  private registry: Registry = {};
  private chain = new Map<string, Promise<unknown>>();
  readonly law: string;
  readonly samples: string;
  private reg: string;
  private prefix: string;

  constructor(db: Nebula, prefix: string, ttlMs: number) {
    this.db = db;
    this.ttl = ttlMs;
    this.prefix = prefix;
    this.law = `${prefix}_law`;
    this.samples = `${prefix}_samples`;
    this.reg = `${prefix}_registry`;
  }

  bucket = (id: string) => `${this.prefix}_ws_${id}`;

  /** Load the law library and sample documents once per version, and the list of workspaces. */
  async init() {
    const law = LAW.map((l) => ({ id: l.id, text: `${l.title} (${l.ref}). ${l.text}`, metadata: { title: l.title, source: l.ref, url: l.url, seed: SEED } }));
    const docs = sampleWorkspace().cases.flatMap((c) => c.docs.map((d) => ({ id: docKey(c.id, d.id), text: docText(d), metadata: { case_id: c.id, doc_id: d.id, seed: SEED } })));
    for (const [bucket, items] of [[this.law, law], [this.samples, docs]] as const) {
      const last = await this.db.get(bucket, items[items.length - 1].id);
      if (last?.meta.seed !== SEED) await this.db.put(bucket, [...items]);
    }
    const r = await this.db.get(this.reg, "registry");
    this.registry = r ? JSON.parse(String(r.meta.data)) : {};
  }

  /** One change at a time for each workspace. */
  private queue<T>(key: string, work: () => Promise<T>): Promise<T> {
    const next = (this.chain.get(key) ?? Promise.resolve()).catch(() => {}).then(work);
    this.chain.set(key, next);
    void next.catch(() => {}).finally(() => this.chain.get(key) === next && this.chain.delete(key));
    return next;
  }

  private async entry(id: string): Promise<Entry> {
    let e = this.cache.get(id);
    if (!e) {
      const saved = this.registry[id] ? await this.db.get(this.bucket(id), "state") : null;
      e = this.cache.get(id) ?? { ws: saved ? JSON.parse(String(saved.meta.data)) : sampleWorkspace(), used: Date.now(), saved: !!saved };
      this.cache.set(id, e);
    }
    e.used = Date.now();
    return e;
  }

  read = async (id: string): Promise<Workspace> => (await this.entry(id)).ws;

  /** Apply a change, store the visitor's own documents for search, then store the workspace. */
  change(id: string, edit: (w: Workspace) => void): Promise<Workspace> {
    return this.queue(id, async () => {
      const e = await this.entry(id);
      const next = structuredClone(e.ws);
      edit(next);
      if (!this.registry[id] && Object.keys(this.registry).length >= MAX_WORKSPACES) throw new Error("registry full");
      const own = (w: Workspace) => new Map(w.cases.flatMap((c) => c.docs.filter((d) => d.own && docText(d)).map((d) => [docKey(c.id, d.id), { c, d }] as const)));
      const [before, after] = [own(e.ws), own(next)];
      const changed = [...after].filter(([k, { d }]) => !before.has(k) || docText(before.get(k)!.d) !== docText(d));
      const gone = [...before.keys()].filter((k) => !after.has(k));
      const bucket = this.bucket(id);
      const known = new Set([...(this.registry[id]?.docs ?? []), ...changed.map(([k]) => k), "state"]);
      // Listed first, so clean-up can find everything even if a later step fails.
      await this.saveRegistry((r) => (r[id] = { used: Date.now(), docs: [...known] }));
      await this.db.put(bucket, [
        ...changed.map(([k, { c, d }]) => ({ id: k, text: docText(d), metadata: { kind: "doc", case_id: c.id, doc_id: d.id } })),
        { id: "state", text: "workspace state", metadata: { kind: "state", data: JSON.stringify(next) } },
      ]);
      for (const k of gone) await this.db.remove(bucket, k);
      if (gone.length) await this.saveRegistry((r) => (r[id].docs = [...known].filter((k) => !gone.includes(k))));
      e.ws = next;
      e.saved = true;
      return next;
    });
  }

  private saveRegistry(edit: (r: Registry) => void): Promise<unknown> {
    return this.queue("registry", async () => {
      const next = structuredClone(this.registry);
      edit(next);
      await this.db.put(this.reg, [{ id: "registry", text: "workspace registry", metadata: { data: JSON.stringify(next) } }]);
      this.registry = next;
    });
  }

  /** Forget a workspace and delete everything stored for it. */
  forget(id: string): Promise<void> {
    return this.queue(id, async () => {
      this.cache.delete(id);
      const r = this.registry[id];
      if (!r) return;
      for (const d of r.docs) await this.db.remove(this.bucket(id), d);
      await this.saveRegistry((all) => delete all[id]);
    });
  }

  async tidy(now = Date.now()) {
    for (const [id, r] of Object.entries(this.registry)) if (now - Math.max(r.used, this.cache.get(id)?.used ?? 0) > this.ttl) await this.forget(id);
    for (const [id, e] of this.cache) if (now - e.used > 3_600_000) this.cache.delete(id);
  }

  setLog = (id: string, caseId: string, entry: Case["log"][number]) =>
    this.change(id, (w) => {
      const c = w.cases.find((x) => x.id === caseId);
      if (c) c.log = [...c.log, entry].slice(-100);
    });
}
