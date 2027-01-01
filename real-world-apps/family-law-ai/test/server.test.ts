import { randomUUID } from "node:crypto";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, test } from "node:test";
import { createApp } from "../server/app.ts";
import { Bedrock } from "../server/bedrock.ts";
import { Nebula } from "../server/nebula.ts";
import { Store } from "../server/store.ts";

const PASSWORD = randomUUID();

// A small stand-in for NebulaDB: same paths, and search returns every match.
const data = new Map<string, Map<string, any>>();
let dbDown = false;
const nebula = createServer(async (req, res) => {
  let b = "";
  for await (const p of req) b += p;
  const out = (s: number, o?: unknown) => (res.writeHead(s, { "content-type": "application/json" }), res.end(o ? JSON.stringify(o) : ""));
  if (dbDown) return out(503, { error: "down" });
  const m = /^\/api\/v1\/bucket\/(\w+)\/(docs\/bulk|doc\/(.+))$/.exec(req.url!);
  if (m) {
    const bucket = data.get(m[1]) ?? data.set(m[1], new Map()).get(m[1])!;
    if (m[2] === "docs/bulk") return JSON.parse(b).items.forEach((i: any) => bucket.set(i.id, i)), out(200, {});
    const id = decodeURIComponent(m[3]);
    if (req.method === "DELETE") return bucket.delete(id), out(204);
    return bucket.has(id) ? out(200, bucket.get(id)) : out(404, {});
  }
  const { sql } = JSON.parse(b);
  const where = [...sql.matchAll(/AND (\w+) = '([^']*)'/g)];
  const rows = [...(data.get(/FROM (\w+)/.exec(sql)![1])?.values() ?? [])].filter((d) => where.every(([, k, v]) => d.metadata[k] === v)).map((d) => ({ id: d.id, fields: { text: d.text, metadata: d.metadata } }));
  out(200, { rows });
});
let modelStatus = 200;
const prompts: string[] = [];
const bedrock = createServer(async (req, res) => {
  let b = "";
  for await (const p of req) b += p;
  assert.equal(req.headers.authorization, "Bearer test-key");
  const u = JSON.parse(b).messages[0].content[0].text;
  prompts.push(u);
  const text = u.startsWith("Sources:") ? "File your statement of issues by Wed, 17 March 2027 [1]. You will win the house [1]." : '{"tools":["check_deadlines"],"search":"dates"}';
  res.writeHead(modelStatus, { "content-type": "application/json" });
  res.end(JSON.stringify(modelStatus === 200 ? { output: { message: { content: [{ text }] } }, stopReason: "end_turn", usage: {} } : { message: "no" }));
});
const listen = (s: any) => new Promise<string>((r) => s.listen(0, "127.0.0.1", () => r(`http://127.0.0.1:${(s.address() as AddressInfo).port}`)));
let base = "";
let store: Store;
let app: ReturnType<typeof createApp>;
before(async () => {
  const db = new Nebula(await listen(nebula));
  store = new Store(db, "t", 1000);
  await store.init();
  app = createApp({ password: PASSWORD, secret: randomUUID(), web: import.meta.dirname, planModel: "p", answerModel: "a", perDay: 5, perHour: 3, secureCookie: true }, db, store, new Bedrock("test-key", "", await listen(bedrock)));
  base = await listen(app);
});
after(() => [nebula, bedrock, app].forEach((s) => (s.closeAllConnections(), s.close())));

const call = (method: string, path: string, body?: unknown, cookie = "", headers: Record<string, string> = {}) => fetch(base + path, { method, headers: { ...(body === undefined ? {} : { "content-type": "application/json" }), cookie, ...headers }, body: body === undefined ? undefined : JSON.stringify(body) });
const login = async () => {
  const r = await call("POST", "/api/login", { password: PASSWORD });
  assert.equal(r.status, 200);
  assert.match(r.headers.get("set-cookie")!, /HttpOnly; SameSite=Strict; .*Secure/);
  return r.headers.get("set-cookie")!.split(";")[0];
};
const cases = async (c: string) => (await (await call("GET", "/api/workspace", undefined, c)).json()).workspace.cases as any[];

test("nothing works without the password", async () => {
  for (const [m, p] of [["GET", "/api/workspace"], ["GET", "/api/law?q=x"], ["PUT", "/api/case"], ["POST", "/api/ask"]]) assert.equal((await call(m, p, m === "GET" ? undefined : {})).status, 401);
  assert.equal((await call("POST", "/api/login", { password: "no" })).status, 401);
  const c = await login();
  assert.equal((await call("GET", "/api/workspace", undefined, c.slice(0, -3) + "abc")).status, 401);
  assert.equal((await call("GET", "/../server/main.ts")).status, 404);
  assert.equal((await call("GET", "/%2e%2e/package.json")).status, 404);
});

test("each visitor sees only their own changes, and they are stored in NebulaDB", async () => {
  const [a, b] = [await login(), await login()];
  const [c] = await cases(a);
  c.client = "Changed";
  c.docs.push({ id: "mine", title: "My note", kind: "letter", date: "2027-01-01", pages: 1, from: "client", include: false, text: "private words" });
  c.docs[0].text = "tampered sample";
  assert.equal((await call("PUT", "/api/case", c, a)).status, 200);
  const saved = (await cases(a))[0];
  assert.equal(saved.client, "Changed");
  assert.notEqual(saved.docs[0].text, "tampered sample");
  assert.notEqual((await cases(b))[0].client, "Changed");
  const ids = async (k: string) => (await (await call("GET", `/api/search?case=${c.id}&q=x`, undefined, k)).json()).ids;
  assert.ok((await ids(a)).includes("mine"));
  assert.ok(!(await ids(b)).includes("mine"));
  const ws = `t_ws_${a.split("=")[1].split(".")[0]}`;
  assert.ok(data.get(ws)!.has(`${c.id}.mine`));
  c.docs.pop();
  await call("PUT", "/api/case", c, a);
  assert.ok(!data.get(ws)!.has(`${c.id}.mine`));
  // A fresh server finds the saved case again.
  const again = new Store((store as any).db, "t", 1000);
  await again.init();
  assert.equal((await again.read(ws.slice(5))).cases[0].client, "Changed");
  // Signing out removes everything.
  assert.equal((await call("POST", "/api/logout", {}, a)).status, 200);
  assert.equal(data.get(ws)!.size, 0);
});

test("bad input is refused, and other sites can't make changes", async () => {
  const c = await login();
  const [k] = await cases(c);
  assert.equal((await call("PUT", "/api/case", { ...k, hearing: "nope" }, c)).status, 400);
  assert.equal((await call("PUT", "/api/case", { ...k, summary: "x".repeat(700_000) }, c)).status, 413);
  assert.equal((await call("PUT", "/api/case", k, c, { "sec-fetch-site": "cross-site" })).status, 403);
  const made = await call("PUT", "/api/case", { ...k, id: "new-one", sample: true, docs: [] }, c);
  assert.equal(made.status, 200);
  assert.equal((await cases(c)).at(-1).sample, false);
  dbDown = true;
  const r = await call("PUT", "/api/case", { ...k, client: "Lost" }, c);
  dbDown = false;
  assert.equal(r.status, 500);
  assert.match((await r.json()).error, /may not be saved/);
  assert.notEqual((await cases(c))[0].client, "Lost");
});

test("the assistant cites, checks, logs, refuses and stops at the limit", async () => {
  const c = await login();
  const ask = async (question: string, extra = {}) => {
    const r = await call("POST", "/api/ask", { caseId: "morgan", question, ...extra }, c);
    return { status: r.status, lines: (await r.text()).trim().split("\n").map((l) => JSON.parse(l)) };
  };
  const ok = (await ask("When is the next date?")).lines.at(-1);
  assert.deepEqual(ok.answer.sentences, [{ text: "File your statement of issues by Wed, 17 March 2027.", cites: [1] }]);
  assert.equal(ok.answer.removed.length, 1);
  assert.equal(ok.sources[0].title, "Deadline calculator");
  const n = prompts.length;
  assert.equal((await ask("How much will I get?")).lines[0].gate.kind, "refuse");
  assert.equal((await ask("Sam has threatened me")).lines[0].gate.kind, "danger");
  assert.equal(prompts.length, n);
  const log = (await cases(c)).find((x) => x.id === "morgan").log.map((l: any) => l.question);
  assert.deepEqual(log, ["When is the next date?", "How much will I get?"]);
  modelStatus = 400;
  assert.match((await ask("When is it due?")).lines.at(-1).error, /could not be reached/);
  modelStatus = 200;
  await ask("When is it due?");
  assert.equal((await ask("When is it due?")).status, 429);
});

test("old workspaces are deleted", async () => {
  const c = await login();
  const [k] = await cases(c);
  await call("PUT", "/api/case", k, c);
  const ws = `t_ws_${c.split("=")[1].split(".")[0]}`;
  assert.ok(data.get(ws)!.size);
  await store.tidy(Date.now() + 5000);
  assert.equal(data.get(ws)!.size, 0);
  assert.ok(data.get("t_law")!.size);
});

test("wrong passwords are limited", async () => {
  let last = 0;
  for (let i = 0; i < 31; i++) last = (await call("POST", "/api/login", { password: "guess" })).status;
  assert.equal(last, 429);
  await login();
});
