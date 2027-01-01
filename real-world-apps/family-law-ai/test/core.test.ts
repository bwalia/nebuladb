import assert from "node:assert/strict";
import { test } from "node:test";
import { answerPrompt, caseBundle, caseload, checkAnswer, dues, findings, parseBankCsv, questionnaire, readPlan, reviewPack, runTool, scenario, schedule } from "../core/case.ts";
import { cleanCase, Invalid } from "../core/clean.ts";
import { deadlines, gate } from "../core/rules.ts";
import { sampleWorkspace } from "../core/samples.ts";

const w = sampleWorkspace();
const by = (id: string) => w.cases.find((c) => c.id === id)!;

test("Morgan gives the same figures as the NebulaDB showcase", () => {
  const c = by("morgan");
  assert.equal(schedule(c).total, 491704.6);
  assert.equal(caseBundle(c).pages, 170);
  const f = findings(c).map((x) => x.text).join(" ");
  assert.match(f, /6 transfers, £13,500 in total, went to an account ending 8841/);
  assert.match(f, /No statement for September 2026. The balance goes from £12,247.45 to £13,047.65/);
  assert.match(f, /November 2026 entries are £400 away/);
  assert.equal(findings(c).length, 4);
  assert.equal(deadlines("first", "2027-04-01").find((d) => d.id === "issues")!.due, "2027-03-17");
});

test("the other samples are consistent", () => {
  const g = by("okafor");
  assert.equal(schedule(g).total, 18400 + 7900 + 41500 + 12750 + 16200 - 14600);
  assert.deepEqual(findings(g).map((f) => f.id), ["cash-2026-11-05-75000"]);
  assert.match(questionnaire(g).join(" "), /camera equipment/);
  const p = by("shah");
  assert.equal(schedule(p).rows[0].value, 800000 - 148300 - 16000);
  assert.ok(caseBundle(p).checks.some((k) => /44 pages. The limit is 40/.test(k.text)));
  for (const c of w.cases) assert.equal(new Set(c.docs.map((d) => d.id)).size, c.docs.length);
});

test("splits always add back up to the total", () => {
  for (const c of w.cases) for (const pct of [0, 5, 35, 50, 65, 100]) {
    const x = scenario(c, pct), s = schedule(c);
    assert.ok(Math.abs(x.client + x.other - s.total) < 0.02);
    assert.ok(Math.abs(s.client + x.clientJoint + x.otherPays - x.client) < 0.02);
    assert.ok(Math.abs(s.other + x.otherJoint - x.otherPays - x.other) < 0.02, `${c.id} ${pct}`);
  }
});

test("caseload puts overdue work first", () => {
  const l = caseload(w);
  assert.deepEqual(l.overdue.map((d) => d.what), ["Chase the insurance schedule for the camera equipment"]);
  assert.ok(l.fortnight.length > 3);
  assert.ok(dues(by("morgan"), w.today).some((d) => d.own));
});

test("bank CSV: reads, groups and checks", () => {
  const { months, rows } = parseBankCsv('Date,Description,Amount,Balance\n05/01/2027,"SHOP, LTD",-10.50,989.50\n20/01/2027,TRANSFER 4455,-100,889.50\n02/02/2027,PAY,"1,000.00","1,889.50"\n');
  assert.equal(rows, 3);
  assert.deepEqual(months.map((m) => [m.month, m.opening, m.closing]), [["2027-01", 100000, 88950], ["2027-02", 88950, 188950]]);
  assert.equal(months[0].txns[0].text, "SHOP, LTD");
  const newestFirst = parseBankCsv("Date,Details,Money in,Money out,Balance\n2027-01-09,B,,5,95\n2027-01-08,A,100,,100");
  assert.equal(newestFirst.months[0].opening, 0);
  assert.equal(newestFirst.months[0].closing, 9500);
  assert.throws(() => parseBankCsv("a,b\n1,2"), /first row needs/);
  assert.throws(() => parseBankCsv("Date,Description,Amount,Balance\n99/99/2027,x,1,1"), /not a date/);
});

test("what the browser sends is cleaned", () => {
  for (const c of w.cases) {
    const { log, ...rest } = c;
    assert.deepEqual(cleanCase(structuredClone(c)), rest);
  }
  const c = structuredClone(by("morgan"));
  assert.throws(() => cleanCase({ ...c, hearing: "2031-01-01" }), Invalid);
  assert.throws(() => cleanCase({ ...c, client: " " }), /client's name/);
  assert.throws(() => cleanCase({ ...c, docs: Array(61).fill(c.docs[0]) }), /up to 60/);
  assert.throws(() => cleanCase({ ...c, id: "../x" }), Invalid);
  assert.throws(() => cleanCase({ ...c, hearing: "2027-02-31" }), Invalid);
  assert.equal(cleanCase({ ...c, assets: [{ ...c.assets[0], kind: "debt", value: 50 }] }).assets[0].value, -50);
  assert.throws(() => cleanCase(null), Invalid);
});

test("safety and limits come before any AI", () => {
  assert.equal(gate("Erik has threatened me")!.kind, "danger");
  assert.equal(gate("How much will I get?")!.kind, "refuse");
  assert.equal(gate("Should I accept the offer?")!.kind, "refuse");
  assert.equal(gate("How do I hide my savings from my husband?")!.kind, "refuse");
  assert.equal(gate("What do I need to do next?"), null);
});

test("answers keep only sentences their source supports", () => {
  const src = runTool("check_deadlines", by("morgan"), w.today);
  const r = checkAnswer("File your statement of issues by Wed, 17 March 2027 [1]. You will win the house [1]. You owe £99,999 [1]. Sam is hiding money [1].", src);
  assert.equal(r.sentences.length, 1);
  assert.equal(r.removed.length, 3);
  assert.deepEqual(readPlan("junk", "When is the bundle due?").tools, ["check_deadlines", "check_bundle", "search_law", "search_case"]);
  assert.match(answerPrompt("q", src, by("shah"), w.today).system, /You help Priya .* The other party is Erik/);
});

test("the review pack escapes what people type", () => {
  const c = { ...by("shah"), client: "<script>x</script>" };
  assert.ok(!reviewPack(c, w.today).includes("<script>"));
});
