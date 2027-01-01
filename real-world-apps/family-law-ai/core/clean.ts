/** Checks and trims everything a browser sends before it is stored. Nothing else is trusted. */
import { FIRST_HEARING, HEARINGS, LAST_HEARING } from "./rules.ts";
import { ASSET_KINDS, DOC_KINDS, type Account, type Asset, type Case, type CaseDoc, type Grade, type Home, type Party, type Task } from "./types.ts";

export class Invalid extends Error {}
const bad = (why: string): never => {
  throw new Invalid(why);
};

type Obj = Record<string, unknown>;
const obj = (v: unknown): Obj => (v && typeof v === "object" && !Array.isArray(v) ? (v as Obj) : bad("Something was missing. Please try again."));
const list = <T,>(v: unknown, max: number, what: string, f: (x: Obj) => T): T[] => (Array.isArray(v) ? (v.length > max ? bad(`This demo allows up to ${max} ${what}.`) : v.map((x) => f(obj(x)))) : []);
const str = (v: unknown, max: number, need?: string): string => {
  const s = typeof v === "string" ? v.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, " ").trim().slice(0, max) : "";
  return s || !need ? s : bad(`Please fill in the ${need}.`);
};
const id = (v: unknown): string => (typeof v === "string" && /^[a-z0-9-]{1,40}$/.test(v) ? v : bad("An id was not valid."));
const one = <T extends string>(v: unknown, of: readonly T[], what: string): T => (of.includes(v as T) ? (v as T) : bad(`Please choose the ${what}.`));
const num = (v: unknown, min: number, max: number, what: string): number => (typeof v === "number" && Number.isFinite(v) && v >= min && v <= max ? v : bad(`Please check the ${what}.`));
export const date = (v: unknown, what = "date"): string => (typeof v === "string" && /^(19|20)\d\d-\d\d-\d\d$/.test(v) && !Number.isNaN(Date.parse(v)) && new Date(v).toISOString().startsWith(v) ? v : bad(`Please check the ${what}.`));
const PARTIES: readonly Party[] = ["client", "other", "joint"];
const BIG = 100_000_000;

const asset = (a: Obj): Asset => {
  const kind = one(a.kind, ASSET_KINDS, "type of item");
  const raw = a.value === null || a.value === undefined ? null : Math.round(num(a.value, -BIG, BIG, "value") * 100) / 100;
  const note = str(a.note, 300);
  return { id: id(a.id), label: str(a.label, 80, "item name"), owner: one(a.owner, PARTIES, "owner"), kind, value: raw === null ? null : kind === "debt" ? -Math.abs(raw) : raw, grade: one<Grade>(a.grade, ["A", "B", "C", "D", "E"], "evidence grade"), evidence: str(a.evidence, 160), ...(note ? { note } : {}) };
};
const doc = (d: Obj): CaseDoc => {
  const kind = one(d.kind, Object.keys(DOC_KINDS) as (keyof typeof DOC_KINDS)[], "type of document");
  return { id: id(d.id), title: str(d.title, 120, "document title"), kind, section: DOC_KINDS[kind], date: date(d.date, "document date"), pages: Math.round(num(d.pages, 1, 2000, "number of pages")), from: one(d.from, [...PARTIES, "court"] as const, "person the document is from"), include: d.include === true, text: str(d.text, 6000), ...(d.own === true ? { own: true } : {}) };
};
const home = (v: unknown): Home | null => {
  if (!v) return null;
  const h = obj(v);
  const appraisals = Array.isArray(h.appraisals) ? h.appraisals.slice(0, 5).map((x) => num(x, 1, BIG, "home value")) : [];
  return appraisals.length ? { appraisals, mortgage: num(h.mortgage, 0, BIG, "mortgage"), saleCostPct: num(h.saleCostPct, 0, 20, "sale costs") } : null;
};
const account = (v: unknown): Account | null => {
  if (!v) return null;
  const a = obj(v);
  const four = (x: unknown) => (typeof x === "string" && /^\d{4}$/.test(x) ? x : bad("Use the last four digits of the account."));
  const pence = (x: unknown) => Math.round(num(x, -BIG * 100, BIG * 100, "amounts"));
  let rows = 0;
  const months = list(a.months, 36, "months of statements", (m) => {
    if (typeof m.month !== "string" || !/^20\d\d-(0[1-9]|1[0-2])$/.test(m.month)) bad("Please check the statement months.");
    const txns = list(m.txns, 1000, "transactions a month", (t) => ({ date: date(t.date, "transaction date"), text: str(t.text, 80), pence: pence(t.pence) }));
    rows += txns.length;
    return { month: m.month as string, opening: pence(m.opening), closing: pence(m.closing), txns };
  });
  if (rows > 1500) bad("This demo allows up to 1,500 transactions in a case.");
  return { holder: one(a.holder, ["client", "other"] as const, "account holder"), last4: four(a.last4), listed: Array.isArray(a.listed) ? a.listed.slice(0, 20).map(four) : [], months };
};

/** A case as the browser may save it. The AI log is kept by the server, so it is not taken from here. */
export function cleanCase(v: unknown): Omit<Case, "log"> {
  const c = obj(v);
  const hearing = date(c.hearing, "hearing date");
  if (hearing < FIRST_HEARING || hearing > LAST_HEARING) bad(`Choose a hearing date between ${FIRST_HEARING} and ${LAST_HEARING}.`);
  const docs = list(c.docs, 60, "documents", doc);
  if (new Set(docs.map((d) => d.id)).size !== docs.length) bad("Two documents have the same id.");
  return {
    id: id(c.id), sample: c.sample === true, client: str(c.client, 60, "client's name"), other: str(c.other, 60, "other person's name"), summary: str(c.summary, 600),
    stage: one(c.stage, HEARINGS.map((h) => h.id), "hearing"), hearing, home: home(c.home), assets: list(c.assets, 80, "items", asset), account: account(c.account), docs,
    done: Array.isArray(c.done) ? [...new Set(c.done.slice(0, 40).map(id))] : [],
    tasks: list(c.tasks, 80, "tasks", (t): Task => ({ id: id(t.id), text: str(t.text, 200, "task"), due: date(t.due, "task date"), done: t.done === true })),
  };
}
