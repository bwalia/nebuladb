/**
 * Family Law AI: one small server for the page, the login, the saved cases
 * and the assistant. No dependencies beyond Node.
 */
import { createHmac, randomBytes, timingSafeEqual, createHash } from "node:crypto";
import { createReadStream, existsSync, statSync } from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import path from "node:path";
import { answerPrompt, checkAnswer, planPrompt, readPlan, rewritePrompt, runTool, searchSql, TOOLS, type Source } from "../core/case.ts";
import { cleanCase, date, Invalid } from "../core/clean.ts";
import { gate } from "../core/rules.ts";
import { sampleWorkspace } from "../core/samples.ts";
import { ModelError, type Bedrock } from "./bedrock.ts";
import type { Nebula } from "./nebula.ts";
import type { Store } from "./store.ts";

export interface Config {
  password: string;
  secret: string;
  web: string;
  planModel: string;
  answerModel: string;
  /** Questions a day for everyone together, and an hour for each visitor. */
  perDay: number;
  perHour: number;
  secureCookie: boolean;
}

const MAX_CASES = 12;
const TYPES: Record<string, string> = { ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css", ".svg": "image/svg+xml", ".woff2": "font/woff2", ".png": "image/png", ".ico": "image/x-icon", ".txt": "text/plain" };
const HEADERS = {
  "content-security-policy": "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
  "x-content-type-options": "nosniff",
  "x-frame-options": "DENY",
  "referrer-policy": "no-referrer",
  "x-robots-tag": "noindex, nofollow",
};

class Refused extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

/** At most `max` in each window for a key. */
class Limit {
  private seen = new Map<string, number[]>();
  private max: number;
  private ms: number;
  constructor(max: number, ms: number) {
    this.max = max;
    this.ms = ms;
  }
  left(key: string, now = Date.now()): number {
    const live = (this.seen.get(key) ?? []).filter((t) => now - t < this.ms);
    if (live.length) this.seen.set(key, live);
    else this.seen.delete(key);
    return this.max - live.length;
  }
  take(key: string, now = Date.now()): boolean {
    if (this.left(key, now) <= 0) return false;
    this.seen.set(key, [...(this.seen.get(key) ?? []), now]);
    return true;
  }
}

export function createApp(cfg: Config, db: Nebula, store: Store, llm: Bedrock): Server {
  const sign = (id: string, until: number) => createHmac("sha256", cfg.secret).update(`${id}.${until}.${cfg.password}`).digest("base64url");
  const same = (a: string, b: string) => timingSafeEqual(createHash("sha256").update(a).digest(), createHash("sha256").update(b).digest());
  const cookie = (value: string, age: number) => `fl_session=${value}; Path=/; HttpOnly; SameSite=Strict; Max-Age=${age}${cfg.secureCookie ? "; Secure" : ""}`;
  // All visitors come through the same proxies, so wrong passwords are limited for everyone together.
  const wrong = new Limit(30, 600_000);
  const day = new Limit(cfg.perDay, 86_400_000);
  const hour = new Limit(cfg.perHour, 3_600_000);
  const saves = new Limit(120, 60_000);
  let running = 0;

  const session = (req: IncomingMessage): string | null => {
    const m = /(?:^|;\s*)fl_session=([a-f0-9]{24})\.(\d{13})\.([\w-]+)/.exec(req.headers.cookie ?? "");
    return m && Number(m[2]) > Date.now() && same(m[3], sign(m[1], Number(m[2]))) ? m[1] : null;
  };
  const json = (res: ServerResponse, status: number, body: unknown, extra: Record<string, string> = {}) => {
    res.writeHead(status, { ...HEADERS, "content-type": "application/json", "cache-control": "no-store", ...extra });
    res.end(JSON.stringify(body));
  };
  const read = async (req: IncomingMessage, max = 600_000): Promise<any> => {
    if (!/^application\/json/.test(req.headers["content-type"] ?? "")) throw new Refused(415, "Send JSON.");
    const parts: Buffer[] = [];
    let size = 0;
    for await (const p of req) {
      size += p.length;
      // Read a little past the limit before answering, or the browser sees a broken connection instead of the message.
      if (size > max + 5_000_000) req.destroy();
      else if (size <= max) parts.push(p);
    }
    if (size > max) throw new Refused(413, "That is too big for this demo.");
    try {
      return JSON.parse(Buffer.concat(parts).toString("utf8"));
    } catch {
      throw new Refused(400, "That request could not be read.");
    }
  };
  const searchLaw = async (q: string) => (await db.query(searchSql(store.law, q))).map((h) => ({ id: h.id, title: `${h.meta.title} (${h.meta.source})`, text: h.text, url: String(h.meta.url) }));
  const searchCase = async (ws: string, caseId: string, q: string) => {
    const c = (await store.read(ws)).cases.find((x) => x.id === caseId);
    if (!c) return [];
    const own = c.docs.some((d) => d.own);
    const [a, b] = await Promise.all([c.sample ? db.query(searchSql(store.samples, q, { case_id: caseId })) : [], own ? db.query(searchSql(store.bucket(ws), q, { kind: "doc", case_id: caseId })) : []]);
    // Own documents and sample documents are ranked separately, so take them in turn.
    const mixed = Array.from({ length: Math.max(a.length, b.length) }, (_, i) => [b[i], a[i]]).flat().filter(Boolean);
    return mixed.flatMap((h) => {
      const d = c.docs.find((x) => x.id === h.meta.doc_id);
      return d ? [{ doc: d.id, title: d.title, text: h.text }] : [];
    });
  };

  async function ask(ws: string, body: any, req: IncomingMessage, res: ServerResponse) {
    const question = typeof body.question === "string" ? body.question.trim().slice(0, 400) : "";
    const w = await store.read(ws);
    const c = w.cases.find((x) => x.id === body.caseId);
    if (!question || !c) throw new Refused(400, "Ask a question about one of your cases.");
    const at = new Date().toLocaleString("en-GB", { timeZone: "Europe/London" });
    const stop = gate(question);
    if (stop && !(stop.kind === "danger" && body.safe === true)) {
      // Nothing about someone's safety goes in a log they may hand to others.
      if (stop.kind === "refuse") await store.setLog(ws, c.id, { at, question, model: "None", result: "Declined before any AI was asked" });
      return json(res, 200, { gate: stop });
    }
    if (hour.left(ws) <= 0) throw new Refused(429, "You have reached this hour's limit of AI questions. Everything else still works.");
    if (day.left("all") <= 0) throw new Refused(429, "Today's limit of AI questions for this demo has been reached. Everything else still works.");
    if (running >= 6) throw new Refused(429, "The assistant is busy. Please try again in a few seconds.");
    hour.take(ws);
    day.take("all");
    running++;
    const gone = new AbortController();
    res.on("close", () => gone.abort());
    res.writeHead(200, { ...HEADERS, "content-type": "application/x-ndjson", "cache-control": "no-store", "x-accel-buffering": "no" });
    const send = (o: unknown) => !res.writableEnded && res.write(`${JSON.stringify(o)}\n`);
    const step = async <T,>(label: string, work: () => Promise<[string, T]>): Promise<T> => {
      const t0 = performance.now();
      const [detail, value] = await work();
      send({ step: { label, detail, ms: Math.round(performance.now() - t0) } });
      return value;
    };
    try {
      send({ start: true });
      const plan = await step("Choose tools", async () => {
        const p = readPlan((await llm.ask(cfg.planModel, planPrompt(question), 1500, gone.signal)).text, question);
        return [p.tools.map((t) => TOOLS[t]).join("; "), p];
      });
      const sources: Source[] = plan.tools.flatMap((t) => runTool(t, c, w.today));
      const [law, docs] = await Promise.all([
        step("Search the law library", async () => {
          const h = (await searchLaw(plan.search)).slice(0, 4);
          return [`${h.length} results from NebulaDB`, h];
        }),
        step("Search the case file", async () => {
          const h = (await searchCase(ws, c.id, plan.search)).slice(0, 4);
          return [`${h.length} results from NebulaDB`, h];
        }),
      ]);
      sources.push(...law.map(({ title, text, url }) => ({ title, text, url })), ...docs);
      const prompt = answerPrompt(question, sources, c, w.today);
      const draft = await step("Write the answer", async () => [`${sources.length} numbered sources`, (await llm.ask(cfg.answerModel, prompt, 4000, gone.signal)).text]);
      let checked = checkAnswer(draft, sources);
      if (checked.removed.length) {
        const again = await step("Check, then rewrite", async () => [`${checked.removed.length} sentences did not match their source`, checkAnswer((await llm.ask(cfg.answerModel, rewritePrompt(prompt, draft, checked.removed), 4000, gone.signal)).text, sources)]);
        if (again.sentences.length >= checked.sentences.length) checked = again;
      }
      const log = { at, question, model: cfg.answerModel, result: `${checked.sentences.length} sentences kept, ${checked.removed.length} removed` };
      await store.setLog(ws, c.id, log).catch((e) => console.error("log not saved:", e.message));
      send({ answer: checked, sources: sources.map(({ title, url, doc }) => ({ title, url, doc })), model: cfg.answerModel, log });
    } catch (e) {
      if (!gone.signal.aborted) {
        console.error("ask failed:", (e as Error).message);
        send({ error: e instanceof ModelError ? e.message : "The case file could not be searched just now. Please try again." });
      }
    } finally {
      running--;
      res.end();
    }
  }

  async function api(req: IncomingMessage, res: ServerResponse, url: URL) {
    const route = `${req.method} ${url.pathname}`;
    // Cookies are SameSite=Strict as well; this stops other sites' forms outright.
    if (req.method !== "GET" && req.headers["sec-fetch-site"] && req.headers["sec-fetch-site"] !== "same-origin") throw new Refused(403, "Open the app to make changes.");
    if (route === "POST /api/login") {
      const b = await read(req, 2000);
      // The right password always works, so nobody can lock others out. It is random and long, which is what stops guessing.
      if (typeof b.password !== "string" || !same(b.password.trim(), cfg.password)) throw wrong.take("all") ? new Refused(401, "That password is not right.") : new Refused(429, "Too many wrong passwords. Please try again in 10 minutes.");
      const id = session(req) ?? randomBytes(12).toString("hex");
      const until = Date.now() + 3 * 86_400_000;
      return json(res, 200, { ok: true }, { "set-cookie": cookie(`${id}.${until}.${sign(id, until)}`, 3 * 86_400) });
    }
    const ws = session(req);
    if (!ws) throw new Refused(401, "Please sign in.");
    const workspace = async () => ({ workspace: await store.read(ws), ai: { model: cfg.answerModel, left: Math.max(0, Math.min(hour.left(ws), day.left("all"))) } });
    if (route === "GET /api/workspace") return json(res, 200, await workspace());
    if (route === "GET /api/law") {
      const q = (url.searchParams.get("q") ?? "").trim().slice(0, 200);
      return json(res, 200, { ids: q ? (await searchLaw(q)).slice(0, 5).map((h) => h.id) : [] });
    }
    if (route === "GET /api/search") {
      const q = (url.searchParams.get("q") ?? "").trim().slice(0, 200);
      return json(res, 200, { ids: q ? (await searchCase(ws, url.searchParams.get("case") ?? "", q)).slice(0, 6).map((h) => h.doc) : [] });
    }
    if (route === "POST /api/ask") return ask(ws, await read(req, 5000), req, res);
    if (route === "POST /api/logout") {
      await read(req, 100);
      await store.forget(ws);
      return json(res, 200, { ok: true }, { "set-cookie": cookie("", 0) });
    }
    if (req.method !== "GET" && !saves.take(ws)) throw new Refused(429, "Too many changes at once. Please wait a moment.");
    if (route === "PUT /api/case") {
      const next = cleanCase(await read(req));
      await store.change(ws, (w) => {
        const i = w.cases.findIndex((c) => c.id === next.id);
        if (i < 0 && w.cases.length >= MAX_CASES) throw new Invalid(`This demo allows up to ${MAX_CASES} cases.`);
        const old = w.cases[i];
        // A new case can't claim to be a sample, and sample documents keep their own text.
        const docs = next.docs.map((d) => {
          const was = old?.docs.find((x) => x.id === d.id);
          return was && !was.own ? { ...was, include: d.include } : { ...d, own: true };
        });
        const saved = { ...next, docs, sample: old?.sample ?? false, log: old?.log ?? [] };
        if (i < 0) w.cases.push(saved);
        else w.cases[i] = saved;
      });
      return json(res, 200, { ok: true });
    }
    if (route === "PUT /api/today") {
      const today = date((await read(req, 200)).today);
      await store.change(ws, (w) => void (w.today = today));
      return json(res, 200, { ok: true });
    }
    if (route === "DELETE /api/case") {
      const id = url.searchParams.get("id");
      await store.change(ws, (w) => void (w.cases = w.cases.filter((c) => c.id !== id)));
      return json(res, 200, { ok: true });
    }
    if (route === "POST /api/reset") {
      await read(req, 100);
      await store.change(ws, (w) => void Object.assign(w, sampleWorkspace()));
      return json(res, 200, await workspace());
    }
    throw new Refused(404, "Not found.");
  }

  function page(req: IncomingMessage, res: ServerResponse, url: URL) {
    let file = path.join(cfg.web, path.normalize(decodeURIComponent(url.pathname)));
    if (!file.startsWith(cfg.web) || !existsSync(file) || !statSync(file).isFile()) {
      if (path.extname(url.pathname)) return json(res, 404, { error: "Not found." });
      file = path.join(cfg.web, "index.html");
    }
    const asset = file.includes(`${path.sep}assets${path.sep}`);
    res.writeHead(200, { ...HEADERS, "content-type": TYPES[path.extname(file)] ?? "application/octet-stream", "cache-control": asset ? "public, max-age=31536000, immutable" : "no-cache" });
    if (req.method === "HEAD") return res.end();
    createReadStream(file).pipe(res);
  }

  return createServer((req, res) => {
    void (async () => {
      const url = new URL(req.url ?? "/", "http://app");
      if (url.pathname === "/livez") return json(res, 200, { ok: true });
      if (url.pathname.startsWith("/api/")) return api(req, res, url);
      if (req.method !== "GET" && req.method !== "HEAD") throw new Refused(405, "Not allowed.");
      return page(req, res, url);
    })().catch((e: Error) => {
      const status = e instanceof Refused ? e.status : e instanceof Invalid ? 400 : e instanceof URIError ? 400 : 500;
      if (status === 500) console.error(`${req.method} ${req.url?.split("?")[0]}:`, e.message);
      if (res.headersSent) return res.end();
      json(res, status, { error: status === 500 ? "The database could not be reached. Your last change may not be saved. Please try again." : e.message });
    });
  });
}
