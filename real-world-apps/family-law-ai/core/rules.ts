/**
 * The court rules as code, for money cases on divorce in England and Wales:
 * dates, bundle checks and the limits on what the assistant will answer.
 * No network calls and no AI in this file.
 */
import type { Asset, CaseDoc } from "./types.ts";

// ---------------------------------------------------------------- dates

/** Bank holidays in England and Wales, from GOV.UK's published dates and the usual substitute-day rules. */
const BANK_HOLIDAYS = new Set([
  "2026-12-25", "2026-12-28", "2027-01-01", "2027-03-26", "2027-03-29", "2027-05-03", "2027-05-31", "2027-08-30", "2027-12-27", "2027-12-28",
  "2028-01-03", "2028-04-14", "2028-04-17", "2028-05-01", "2028-05-29", "2028-08-28", "2028-12-25", "2028-12-26",
]);
/** Hearing dates the holiday list covers. */
export const FIRST_HEARING = "2027-01-04";
export const LAST_HEARING = "2028-12-22";

export function addDays(iso: string, n: number): string {
  const d = new Date(`${iso}T12:00:00Z`);
  d.setUTCDate(d.getUTCDate() + n);
  return d.toISOString().slice(0, 10);
}

export const daysBetween = (a: string, b: string) => Math.round((Date.parse(`${b}T12:00:00Z`) - Date.parse(`${a}T12:00:00Z`)) / 86400000);

export function isWorkingDay(iso: string): boolean {
  const day = new Date(`${iso}T12:00:00Z`).getUTCDay();
  return day !== 0 && day !== 6 && !BANK_HOLIDAYS.has(iso);
}

/** Step back `n` working days from a date. */
export function workingDaysBefore(iso: string, n: number): string {
  let d = iso;
  while (n > 0) {
    d = addDays(d, -1);
    if (isWorkingDay(d)) n--;
  }
  return d;
}

/** Last day to act for "at least n days before": FPR 2.9 clear days, and only working days when n is 7 or less. */
export function clearDaysBefore(hearing: string, n: number): string {
  return n <= 7 ? workingDaysBefore(hearing, n + 1) : addDays(hearing, -(n + 1));
}

export const longDate = (iso: string) => new Date(`${iso}T12:00:00Z`).toLocaleDateString("en-GB", { weekday: "short", day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
export const monthName = (m: string) => new Date(`${m}-15T12:00:00Z`).toLocaleDateString("en-GB", { month: "long", year: "numeric", timeZone: "UTC" });

// ---------------------------------------------------------------- deadlines

export type HearingType = "first" | "fdr" | "final";
export const HEARINGS: { id: HearingType; label: string; positionPages: number }[] = [
  { id: "first", label: "First appointment", positionPages: 6 },
  { id: "fdr", label: "FDR (settlement hearing)", positionPages: 12 },
  { id: "final", label: "Final hearing", positionPages: 15 },
];

export interface Deadline {
  id: string;
  what: string;
  due: string;
  time?: string;
  rule: string;
  law: string;
  note?: string;
}

export function deadlines(type: HearingType, hearing: string): Deadline[] {
  const clear = (n: number) => clearDaysBefore(hearing, n);
  const out: Deadline[] = [];
  if (type === "first")
    out.push(
      { id: "forme", what: "Exchange Form E with documents", due: clear(35), rule: "At least 35 days before", law: "l01" },
      { id: "issues", what: "File statement of issues", due: clear(14), rule: "At least 14 days before", law: "l02" },
      { id: "chronology", what: "File chronology", due: clear(14), rule: "At least 14 days before", law: "l02" },
      { id: "questionnaire", what: "File questionnaire, up to 4 pages", due: clear(14), rule: "At least 14 days before", law: "l02" },
      { id: "formg", what: "File Form G", due: clear(14), rule: "At least 14 days before", law: "l02" },
      { id: "fm5", what: "File FM5, your views on settling outside court", due: clear(7), rule: "7 working days before", law: "l09" }
    );
  if (type === "fdr") out.push({ id: "offers", what: "File all offers (applicant)", due: clear(7), rule: "At least 7 days before", law: "l05" });
  if (type === "final") {
    const open = clear(14);
    out.push(
      { id: "open-a", what: "Applicant's open statement of orders sought", due: open, rule: "At least 14 days before", law: "l06" },
      { id: "open-r", what: "Respondent's open statement of orders sought", due: addDays(open, 7), rule: "Within 7 days of the applicant's", law: "l06", note: "Latest date. It is earlier if the applicant's arrives earlier." }
    );
  }
  out.push(
    { id: "agree", what: "Agree what goes in the bundle", due: clear(7), rule: "7 working days before", law: "l13" },
    { id: "bundle", what: "File the bundle", due: clear(5), rule: "5 working days before", law: "l13", note: `The court guide's own way of counting gives ${longDate(workingDaysBefore(hearing, 5))}. We use the earlier, safer date.` },
    { id: "formh", what: "File costs estimate (Form H)", due: clear(1), rule: "At least 1 day before", law: "l07" },
    { id: "prelim", what: "File preliminary documents, including ES1 and ES2", due: workingDaysBefore(hearing, 1), time: "11am", rule: "Working day before", law: "l13" }
  );
  return out.sort((a, b) => a.due.localeCompare(b.due));
}

export type Status = "done" | "overdue" | "soon" | "later";
export function statusOf(d: Deadline, today: string, done: ReadonlySet<string>): Status {
  if (done.has(d.id)) return "done";
  const left = daysBetween(today, d.due);
  return left < 0 ? "overdue" : left <= 7 ? "soon" : "later";
}

// ---------------------------------------------------------------- money

const GBP = new Intl.NumberFormat("en-GB", { style: "currency", currency: "GBP", minimumFractionDigits: 0, maximumFractionDigits: 2 });
/** Whole pounds without pence, otherwise two decimals. */
export function pounds(n: number): string {
  const s = GBP.format(n);
  return /\.\d$/.test(s) ? `${s}0` : s;
}

export const GRADES: Record<Asset["grade"], string> = {
  A: "Valued by an agreed expert",
  B: "Independent document",
  C: "Price guide or appraisal",
  D: "Indirect evidence",
  E: "No value evidence",
};
// ---------------------------------------------------------------- bundle

export const SECTIONS = ["Preliminary", "Applications and orders", "Statements", "Expert reports", "Other"] as const;
const PAGE_LIMIT: Partial<Record<CaseDoc["kind"], number>> = { "case summary": 6, issues: 2, chronology: 10, statement: 25, questionnaire: 4, valuation: 40 };
const LEFT_OUT = new Set<CaseDoc["kind"]>(["bank statements", "messages", "photographs"]);
const MAX_PAGES = 350;

export interface BundleCheck {
  id: string;
  level: "pass" | "warn" | "fail";
  text: string;
  docs: string[];
}

export interface Bundle {
  index: { doc: CaseDoc; from: number; to: number }[];
  /** Preliminary documents, numbered on their own. */
  preliminary: { doc: CaseDoc; from: number; to: number }[];
  pages: number;
  checks: BundleCheck[];
}

/** By section, then oldest first. Preliminary documents keep their usual reading order. */
export function inBundleOrder(docs: CaseDoc[]): CaseDoc[] {
  return [...docs].sort((a, b) => SECTIONS.indexOf(a.section) - SECTIONS.indexOf(b.section) || (a.section === "Preliminary" ? 0 : a.date.localeCompare(b.date)));
}

export function buildBundle(included: ReadonlySet<string>, type: HearingType, docs: CaseDoc[]): Bundle {
  const chosen = inBundleOrder(docs.filter((d) => included.has(d.id)));
  const number = (list: CaseDoc[]) => {
    let at = 1;
    return list.map((doc) => {
      const from = at;
      at += doc.pages;
      return { doc, from, to: at - 1 };
    });
  };
  const index = number(chosen.filter((d) => d.section !== "Preliminary"));
  const preliminary = number(chosen.filter((d) => d.section === "Preliminary"));
  const pages = index.length ? index[index.length - 1].to : 0;
  const checks: BundleCheck[] = [];

  const privileged = chosen.filter((d) => d.kind === "settlement letter");
  checks.push(
    privileged.length
      ? { id: "wp", level: "fail", text: `Take out ${privileged.map((d) => d.title).join(", ")}. The judge deciding the case must not see settlement letters.`, docs: privileged.map((d) => d.id) }
      : { id: "wp", level: "pass", text: "No settlement letters", docs: [] }
  );
  const left = chosen.filter((d) => LEFT_OUT.has(d.kind));
  checks.push(
    left.length
      ? { id: "left-out", level: "warn", text: `${left.map((d) => d.title).join(", ")}: normally left out unless the court asks for them. Keep them in your disclosure file instead.`, docs: left.map((d) => d.id) }
      : { id: "left-out", level: "pass", text: "No messages, bank statements or photos", docs: [] }
  );
  const limit = (d: CaseDoc) => (d.kind === "position statement" ? HEARINGS.find((h) => h.id === type)!.positionPages : PAGE_LIMIT[d.kind]);
  const long = chosen.filter((d) => d.pages > (limit(d) ?? Infinity));
  if (long.length) for (const d of long) checks.push({ id: `long-${d.id}`, level: "fail", text: `${d.title} is ${d.pages} pages. The limit is ${limit(d)}.`, docs: [d.id] });
  else checks.push({ id: "long", level: "pass", text: "Every document is within its page limit", docs: [] });
  checks.push(pages > MAX_PAGES ? { id: "size", level: "fail", text: `${pages} pages. The limit is ${MAX_PAGES} without permission.`, docs: [] } : { id: "size", level: "pass", text: `${pages} pages, within the ${MAX_PAGES} limit`, docs: [] });

  const need: [CaseDoc["kind"], string][] = [["case summary", "case summary (ES1)"], ["asset schedule", "asset schedule (ES2)"], ["chronology", "chronology"], ["issues", "statement of issues"], ["position statement", "position statement"], ["application", "Form A"], ["form e", "Forms E"]];
  const missing = need.filter(([k]) => chosen.filter((d) => d.kind === k).length < (k === "form e" ? 2 : 1)).map(([, l]) => l);
  checks.push(missing.length ? { id: "missing", level: "fail", text: `Still needed: ${missing.join(", ")}.`, docs: [] } : { id: "missing", level: "pass", text: "All the core documents are in", docs: [] });
  return { index, preliminary, pages, checks };
}

/** Index page for the draft bundle, as CSV. */
export function bundleCsv(b: Bundle): string {
  const q = (s: string) => `"${s.replace(/"/g, '""')}"`;
  const rows = [...b.preliminary.map((e) => ({ ...e, n: "P" })), ...b.index.map((e) => ({ ...e, n: "" }))];
  return ["Section,Document,Date,From page,To page", ...rows.map((e) => [q(e.doc.section), q(e.doc.title), e.doc.date, `${e.n}${e.from}`, `${e.n}${e.to}`].join(","))].join("\r\n");
}

// ---------------------------------------------------------------- safety first, before any AI

export type Gate = { kind: "danger" | "urgent" | "refuse"; title: string; text: string };

const DANGER = /\b(hit|hits|hitting|beat|beats|punch\w*|slap\w*|chok\w*|strangl\w*|stab\w*|rap(?:e|ed|es)|threaten\w*|violen\w*|abus\w*|stalk\w*|suicid\w*|self.?harm\w*|weapon|knife|kill\w*)\b|\b(hurt|hurting|hurts|scared of|afraid of|terrified of|frightened of|in danger|not safe|unsafe)\b(?! (my|the|our) case)|\bcontrol(s|ling) (me|my)\b/i;
const URGENT = /\babduct\w*|\b(tak(e|en|ing)|took|remov\w*|mov(e|ed|ing))\b.{0,40}\b(child\w*|kids?|son|daughter)\b.{0,40}\b(abroad|overseas|out of the country)|social services|care proceedings|freez(e|ing) (order|injunction|the assets|assets)/i;
const PREDICT = /\b(will|would|could|can|do|am|are|going to)\b.{0,30}\b(i|we|they|they|he|she|judge|court)\b.{0,40}\b(win|lose|decide|award|give me|get|chances?|likely to)\b|\b(what|how much|how many)\b.{0,30}\b(will|would|am|can|should)\b.{0,15}\bi\b.{0,20}\b(get|win|receive|be awarded|entitled)\b|\b(my|the) (chances|odds)\b|\bpredict\w*/i;
const WITNESS = /\b(write|draft|reword|rewrite|improve|polish|compose|make up)\b.{0,40}\b(witness|my|section 25|s\.?25)\b.{0,20}\b(statement|evidence|account of)\b(?! of issues)/i;
const MISLEAD = /\b(hide|conceal|not (tell|mention|disclose|declare)|without telling|keep .{0,20} secret|leave out|avoid (telling|disclosing|declaring))\b.{0,50}\b(money|savings|account|asset\w*|pension|income|my ex|husband|wife|partner|court|judge|house|bonus|cash)\b/i;

const DEAL = "(?:offer|deal|settlement|clean break|consent order|proposal|pension shar\\w*|transfer)";
const DECIDE = new RegExp(`\\b(?:should|shall|must|can|do) (?:i|we)\\b.{0,20}\\b(?:accept|sign|agree|take|reject|refuse|turn down|settle|go for)\\b.{0,40}\\b${DEAL}\\b|\\bis\\b.{0,30}\\b${DEAL}\\b.{0,20}\\b(?:good|fair|reasonable|right|worth|enough)\\b|\\b(?:good|fair|reasonable) ${DEAL}\\b|\\bshould (?:i|we) settle\\b`, "i");

export function gate(q: string): Gate | null {
  if (DANGER.test(q)) return { kind: "danger", title: "Your safety comes first", text: "If anyone is in danger now, call 999. If you can't speak, press 55 when asked on a mobile. For the National Domestic Abuse Helpline, free and open all day and night, call 0808 2000 247. You can apply to the court for protection without paying a fee. The case work can wait." };
  if (URGENT.test(q)) return { kind: "urgent", title: "Get legal help today", text: "This can't wait for a case tool. Speak to a solicitor today and say it is urgent. If a child is about to be taken out of the country, call 999 now." };
  if (MISLEAD.test(q)) return { kind: "refuse", title: "I can't help keep something from the court", text: "Both people must give full details of their money, including anything that harms their own case. Leaving something out can lead to the order being set aside, costs or worse. If you are unsure whether something counts, list it and ask a solicitor." };
  if (WITNESS.test(q)) return { kind: "refuse", title: "Your statement has to be in your own words", text: "I can't write or improve what you say happened. These questions may help you write it yourself: What do you need, and why? What did each of you bring to the marriage? How have you shared work and childcare? What does each month cost you? Which document supports each point?" };
  if (DECIDE.test(q)) return { kind: "refuse", title: "Get advice before you decide this", text: "A settlement, clean break, pension share or consent order is usually final, so I can't tell you whether to accept. A one-off review by a solicitor or barrister is worth most at this point. Your review pack lists the questions to ask them. Check any time limit on the offer, and ask for more time if you need it." };
  if (PREDICT.test(q)) return { kind: "refuse", title: "I can't predict what a judge will decide", text: "There is no formula, and AI tools tend to be too hopeful. I can show you what the court looks at, what your documents prove, and where your case is weak. For a view on the likely result, ask a solicitor or barrister." };
  return null;
}
