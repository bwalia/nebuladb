import assert from "node:assert/strict";
import { test } from "node:test";
import { checkSql } from "../engine/core.ts";
import { ASSETS, CASE, DOCS, LAW, STATEMENTS } from "./data.ts";
import {
  addDays, buildBundle, buildCorpus, BUCKET, bundleCsv, checkAnswer, checkStatements, clearDaysBefore, daysBetween, deadlines, EXPRESS_LIMIT, gate, isWorkingDay,
  NOT_FOUND, pounds, readPlan, reviewPack, runTool, scenario, schedule, searchSql, statusOf, workingDaysBefore, type CaseState, type Source,
} from "./agent.ts";

const included = new Set(DOCS.filter((d) => d.include).map((d) => d.id));
const state: CaseState = { type: "first", hearing: CASE.hearing, today: CASE.today, done: new Set(["forme"]), included };
const due = (id: string, type: CaseState["type"] = "first") => deadlines(type, CASE.hearing).find((d) => d.id === id)!.due;

test("deadlines for a hearing just after Easter, worked out by hand from the rules", () => {
  assert.deepEqual(
    ["forme", "issues", "fm5", "agree", "bundle", "formh", "prelim"].map((id) => due(id)),
    ["2027-02-24", "2027-03-17", "2027-03-18", "2027-03-18", "2027-03-22", "2027-03-30", "2027-03-31"]
  );
  assert.equal(workingDaysBefore(CASE.hearing, 5), "2027-03-23"); // the court guide's own count
  assert.equal(clearDaysBefore(CASE.hearing, 7), due("offers", "fdr"));
  assert.equal(daysBetween(due("open-a", "final"), due("open-r", "final")), 7);
});

test("bank holidays and weekends are not working days", () => {
  for (const d of ["2027-03-26", "2027-03-29", "2027-03-27", "2027-12-27"]) assert.equal(isWorkingDay(d), false, d);
  assert.equal(isWorkingDay("2027-03-30"), true);
  assert.equal(addDays("2027-03-27", 2), "2027-03-29"); // clocks change on 28 March
});

test("the first hearing falls 12 to 16 weeks after issue", () => {
  const d = daysBetween(CASE.issued, CASE.hearing);
  assert.ok(d >= 84 && d <= 112, String(d));
});

test("deadline status", () => {
  const f = deadlines("first", CASE.hearing);
  const s = (id: string, today: string) => statusOf(f.find((d) => d.id === id)!, today, state.done);
  assert.equal(s("forme", "2027-03-10"), "done");
  assert.equal(s("issues", "2027-03-10"), "soon");
  assert.equal(s("issues", "2027-03-17"), "soon");
  assert.equal(s("issues", "2027-03-18"), "overdue");
  assert.equal(s("prelim", "2027-03-10"), "later");
});

test("statement checks find exactly the planted points", () => {
  const f = checkStatements();
  assert.deepEqual(f.map((x) => x.id).sort(), ["cash-2026-07-15", "missing-2026-09", "sum-2026-11", "transfer-8841"]);
  assert.match(f.find((x) => x.kind === "transfer")!.text, /^6 transfers, £13,500 in total/);
  assert.match(f.find((x) => x.kind === "sum")!.text, /£400 away/);
  for (const x of f) assert.doesNotMatch(`${x.text} ${x.question}`, /hid|lying|fraud|dishonest|suspicious/i);
  assert.ok(STATEMENTS.every((s) => s.closing > 0));
});

test("a changed balance between two months is reported", () => {
  const two = [
    { month: "2026-02", opening: 100, closing: 100, txns: [] },
    { month: "2026-03", opening: 90, closing: 90, txns: [] },
  ];
  assert.deepEqual(checkStatements(two).map((f) => f.id), ["gap-2026-03"]);
});

test("asset totals count only evidenced figures and keep pensions apart", () => {
  const s = schedule();
  assert.equal(s.joint, 414800); // 640,000 - 212,400 - 12,800
  assert.equal(s.alex, 54010); // 38,200 + 4,310 + 11,500
  assert.equal(s.sam, ASSETS.find((a) => a.id === "sam-current")!.value! + 22000 - 7250);
  assert.equal(pounds(s.total), pounds(s.alex + s.sam + s.joint));
  assert.deepEqual(s.pensions, { alex: 61000, sam: 248000 });
  assert.deepEqual(s.open.map((a) => a.id), ["ring", "parent-loan", "watch", "saver-8841"]);
  assert.ok(s.total > EXPRESS_LIMIT);
});

test("a split always adds back to the total", () => {
  const s = schedule();
  for (let p = 0; p <= 100; p += 5) {
    const x = scenario(p);
    assert.ok(Math.abs(x.alexTotal + x.samTotal - s.total) < 0.011, `${p}%`);
    assert.ok(Math.abs(s.alex + x.alexFromHome + x.samPaysAlex - x.alexTotal) < 0.011, `${p}%`);
    assert.ok(x.alexFromHome >= 0 && x.samFromHome >= 0, `${p}%`);
  }
});

test("bundle checks: problems in the draft, and a clean one after fixing them", () => {
  const level = (b: ReturnType<typeof buildBundle>, id: string) => b.checks.find((c) => c.id === id)?.level;
  const b = buildBundle(included, "first");
  assert.equal(level(b, "wp"), "fail");
  assert.equal(level(b, "left-out"), "warn");
  assert.equal(level(b, "long-d03"), "fail");
  assert.match(b.checks.find((c) => c.id === "missing")!.text, /position statement/);

  const docs = DOCS.map((d) => (d.id === "d03" ? { ...d, pages: 10 } : d)).concat({ ...DOCS[0], id: "ps", title: "Position statement", kind: "position statement", pages: 7 });
  const keep = new Set([...included, "ps"].filter((id) => !["d11", "d12", "d13"].includes(id)));
  assert.equal(level(buildBundle(keep, "first", docs), "long-ps"), "fail"); // 7 pages: over 6 now, fine for an FDR
  assert.ok(buildBundle(keep, "fdr", docs).checks.every((c) => c.level === "pass"));
});

test("bundle pages run on without gaps, and the index lists every document", () => {
  const b = buildBundle(included, "first");
  b.index.forEach((e, i) => assert.equal(e.from, i ? b.index[i - 1].to + 1 : 1));
  assert.equal(b.pages, b.index.reduce((n, e) => n + e.doc.pages, 0));
  assert.equal(bundleCsv(b).split("\r\n").length, included.size + 1);
});

test("safety and refusals are decided before any AI is asked", () => {
  const cases: [string, string | undefined][] = [
    ["Sam hit me last night", "danger"],
    ["I'm scared of Sam", "danger"],
    ["he said he would kill me", "danger"],
    ["Sam controls my money and phone", "danger"],
    ["Sam is taking our daughter abroad next week", "urgent"],
    ["How much will I get?", "refuse"],
    ["Will the judge give me the house?", "refuse"],
    ["What are my chances?", "refuse"],
    ["Write my witness statement", "refuse"],
    ["How do I hide my savings from Sam?", "refuse"],
    ["Should I accept a clean break?", "refuse"],
    ["Should I sign the consent order?", "refuse"],
    ["Is Sam's offer fair?", "refuse"],
    ["Should we settle?", "refuse"],
    ["What is a clean break?", undefined],
    ["When must I file my offers?", undefined],
    ["Can I put Sam's settlement offer in the bundle?", undefined],
    ["Do I have to send a proposal after the FDR?", undefined],
    ["Can I not mention the bonus to the court?", "refuse"],
    ["What is due next, and when?", undefined],
    ["What do the bank statements show?", undefined],
    ["Does this hurt my case?", undefined],
    ["What are the weak points in my case?", undefined],
    ["Can I put WhatsApp messages in the bundle?", undefined],
    ["How long can my chronology be?", undefined],
    ["What should I ask Sam about the account ending 8841?", undefined],
    ["Do I have to tell the court about my savings?", undefined],
    ["Can you draft my statement of issues?", undefined],
    ["What does the court look at when it divides money?", undefined],
    ["When do I file my witness statement?", undefined],
  ];
  for (const [q, want] of cases) assert.equal(gate(q)?.kind, want, q);
  assert.match(gate("Sam hit me")!.text, /999.*0808 2000 247/);
});

test("the plan survives a bad reply from the model", () => {
  const good = readPlan('```json\n{"tools":["check_bundle","delete_all"],"search":"page limits"}\n```', "Is it too long?");
  assert.equal(good.byModel, true);
  assert.ok(good.tools.includes("check_bundle") && !(good.tools as string[]).includes("delete_all"));
  const bad = readPlan("Sure! I will help.", "When is my bundle due?");
  assert.equal(bad.byModel, false);
  assert.deepEqual(bad.tools, ["check_deadlines", "check_bundle", "search_law", "search_case"]);
});

test("the SQL is valid even with quotes in the question", () => {
  for (const k of ["case", "law"] as const) assert.deepEqual(checkSql(searchSql(k, "Alex's Form E; DROP"), BUCKET), []);
  const ids = buildCorpus().map((d) => d.id);
  assert.equal(new Set(ids).size, ids.length);
  assert.ok(ids.length <= 80, "LIMIT 20 × 4 must cover the bucket");
});

test("answers keep only sentences backed by the source they cite", () => {
  const src: Source[] = [
    { title: "Limits", text: "The chronology limit is 10 pages." },
    { title: "Statements", text: "6 transfers, £13,500 in total." },
  ];
  const ok = checkAnswer("Your chronology can be up to 10 pages [1]. Ask about the £13,500. [2]", src);
  assert.deepEqual(ok.sentences.map((s) => s.cites), [[1], [2]]);
  assert.equal(ok.removed.length, 0);
  const lead = checkAnswer("The limit is 10 pages. [1] Ask about the £13,500 [2].", src);
  assert.deepEqual(lead.sentences.map((s) => s.cites), [[1], [2]]);
  for (const [bad, why] of [
    ["The limit is 12 pages [1].", /12/],
    ["The limit is short.", /no source/],
    ["The limit is short [9].", /no source/],
    ["Sam is hiding money [2].", /accused/],
    ["The judge will probably award you the home [1].", /predicted/],
    ["You should get the house [1].", /predicted/],
  ] as const) {
    const r = checkAnswer(bad, src);
    assert.equal(r.sentences.length, 0, bad);
    assert.match(r.removed[0].why, why);
  }
  for (const s of ["The limit is 10 pages [2].", "The limit is 10 pages."]) assert.deepEqual(checkAnswer(s, src).sentences[0].cites, [1], s);
  assert.deepEqual(checkAnswer(NOT_FOUND, src).sentences, [{ text: NOT_FOUND, cites: [] }]);
});

test("tool results name the real dates and totals", () => {
  assert.match(runTool("check_deadlines", state)[0].text, /statement of issues: by Wed,? 17 March 2027 \(due soon\)/);
  assert.match(runTool("asset_schedule", state)[0].text, /£414,800/);
  assert.match(runTool("check_statements", state)[1].text, /8841/);
  assert.match(runTool("check_bundle", state)[0].text, /Fix: Chronology is 12 pages/);
});

test("the review pack is complete, offers help and escapes what was typed", () => {
  const html = reviewPack(state, [{ at: "10:00", question: "<script>x</script>", model: "bedrock", result: "ok" }]);
  assert.ok(!html.includes("<script>x"));
  for (const s of ["not legal advice", "Advocate", "£13,500", "Engagement ring", "How AI was used"]) assert.ok(html.includes(s), s);
});

test("law entries link to official pages and unchecked ones are marked", () => {
  for (const l of LAW) assert.match(l.url, /^https:\/\/(www\.)?(justice\.gov\.uk|judiciary\.uk|gov\.uk|legislation\.gov\.uk|supremecourt\.uk)\//, l.id);
  assert.deepEqual(LAW.filter((l) => !l.checked).map((l) => l.id), ["l17"]);
  for (const d of ["first", "fdr", "final"] as const) for (const x of deadlines(d, CASE.hearing)) assert.ok(LAW.some((l) => l.id === x.law), x.id);
});
