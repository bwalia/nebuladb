/**
 * Family Law Case Manager: a prototype for someone in England and Wales
 * preparing their own money case on divorce, on an invented family.
 *
 * NebulaDB stores and searches the case file and the law library. Code works
 * out dates, totals and checks (agent.ts). The AI model, Amazon Bedrock or
 * any other provider the server has, picks tools and words the answer.
 */
import { useEffect, useMemo, useState, type ReactNode } from "react";
import { api, type AiModelInfo } from "../../api";
import { ensureSeeded } from "../../rag/seed";
import { flatFields } from "../engine/core";
import { Banner, ModelPicker, useLabEnv } from "../shell";
import { CASE, DOCS, LAW, LAW_CHECKED, REVIEW_LINKS, STATEMENT_ACCOUNT, STATEMENTS } from "./data";
import {
  answerPrompt, BUCKET, buildBundle, buildCorpus, bundleCsv, checkAnswer, checkStatements, CORPUS_VERSION, counted, daysBetween, deadlines, EXPRESS_LIMIT,
  FIRST_HEARING, gate, GRADES, HEARINGS, inBundleOrder, LAST_HEARING, lawyerQuestions, longDate, monthName, planPrompt, pounds, questionnaire, readPlan, reviewPack, rewritePrompt,
  runTool, scenario, schedule, searchSql, SECTIONS, statusOf, TOOLS, type CaseState, type Checked, type Gate, type HearingType, type LogEntry, type Source, type Status, type Tool,
} from "./agent";

type View = "overview" | "deadlines" | "money" | "statements" | "bundle" | "law" | "assistant" | "review";
const VIEWS: { id: View; label: string }[] = [
  { id: "overview", label: "Overview" },
  { id: "deadlines", label: "Deadlines" },
  { id: "money", label: "Money" },
  { id: "statements", label: "Bank statements" },
  { id: "bundle", label: "Court bundle" },
  { id: "law", label: "Law library" },
  { id: "assistant", label: "AI assistant" },
  { id: "review", label: "Lawyer review" },
];

const STATUS: Record<Status, { label: string; cls: string }> = {
  done: { label: "Done", cls: "text-ok" },
  overdue: { label: "Overdue", cls: "text-bad" },
  soon: { label: "Due soon", cls: "text-warn" },
  later: { label: "Later", cls: "text-gray-500 dark:text-muted" },
};

const body = "text-sm text-gray-700 dark:text-muted";
const strong = "font-medium text-black dark:text-ink";
const th = "py-2 pr-3 text-left text-xs font-medium text-gray-500 dark:text-muted";
const td = "py-2 pr-3 align-top";
const row = "border-t border-gray-200 dark:border-edge";

function save(name: string, text: string, type: string) {
  const url = URL.createObjectURL(new Blob([text], { type }));
  Object.assign(document.createElement("a"), { href: url, download: name }).click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function toggled(set: ReadonlySet<string>, id: string): Set<string> {
  const next = new Set(set);
  if (!next.delete(id)) next.add(id);
  return next;
}

function Card({ title, note, children }: { title: string; note?: string; children: ReactNode }) {
  return (
    <section className="card">
      <h3 className="text-base font-semibold text-black dark:text-ink">{title}</h3>
      {note && <p className={`mt-1 ${body}`}>{note}</p>}
      <div className="mt-3">{children}</div>
    </section>
  );
}

const Link = ({ href, children }: { href: string; children: ReactNode }) => (
  <a href={href} target="_blank" rel="noreferrer" className="text-accent underline underline-offset-2">
    {children}
  </a>
);

// ---------------------------------------------------------------- page

export function FamilyLawTab() {
  const env = useLabEnv();
  const [view, setView] = useState<View>("overview");
  const [type, setType] = useState<HearingType>("first");
  const [hearing, setHearing] = useState(CASE.hearing);
  const [today, setToday] = useState(CASE.today);
  const [done, setDone] = useState<ReadonlySet<string>>(new Set(["forme"]));
  const [included, setIncluded] = useState<ReadonlySet<string>>(() => new Set(DOCS.filter((d) => d.include).map((d) => d.id)));
  const [log, setLog] = useState<LogEntry[]>([]);
  const [ask, setAsk] = useState<string | null>(null);
  const [seed, setSeed] = useState<{ status: "loading" | "ready" | "error"; error?: string }>({ status: "loading" });

  useEffect(() => {
    let live = true;
    ensureSeeded(BUCKET, buildCorpus(), CORPUS_VERSION)
      .then(() => live && setSeed({ status: "ready" }))
      .catch((e: Error) => live && setSeed({ status: "error", error: e.message }));
    return () => {
      live = false;
    };
  }, []);

  const state: CaseState = useMemo(() => ({ type, hearing, today, done, included }), [type, hearing, today, done, included]);
  const goAsk = (q: string) => {
    setAsk(q);
    setView("assistant");
  };
  const downloadPack = () => save("review-pack-demo.html", reviewPack(state, log), "text/html");

  return (
    <div className="space-y-4">
      <Banner kind="info">
        <b>Prototype with an invented family. England and Wales only.</b> It is not legal advice and it does not file anything. Please don&apos;t type real names or case details: anything you ask goes to the AI model chosen in the assistant.{" "}
        <button className="font-medium text-accent underline underline-offset-2" onClick={() => window.location.replace("https://www.bbc.co.uk/weather")}>
          Leave this page quickly
        </button>
      </Banner>

      <section className="card flex flex-wrap items-center justify-between gap-3 !border-accent/40" aria-label="Lawyer review offer">
        <div className="min-w-0 flex-1 basis-72">
          <div className={strong}>Want a solicitor or barrister to check this?</div>
          <p className={body}>It&apos;s optional, and you can ask at any stage. Your papers are already gathered in one pack for them to read.</p>
        </div>
        <button className="btn" onClick={() => setView("review")}>
          See your options
        </button>
      </section>

      <nav className="flex flex-wrap gap-x-1 border-b border-gray-200 dark:border-edge" aria-label="Case sections">
        {VIEWS.map((v) => (
          <button key={v.id} className={`tab-btn ${view === v.id ? "tab-btn-active" : ""}`} aria-current={view === v.id ? "page" : undefined} onClick={() => setView(v.id)}>
            {v.label}
          </button>
        ))}
      </nav>

      {seed.status === "error" && (
        <Banner kind="bad">
          The case file could not be loaded into NebulaDB ({seed.error}). Dates, totals and checks still work. Search and the assistant need the database.
        </Banner>
      )}

      {view === "overview" && <Overview state={state} go={setView} ask={goAsk} />}
      {view === "deadlines" && <Deadlines state={state} setType={setType} setHearing={setHearing} setToday={setToday} toggle={(id) => setDone(toggled(done, id))} />}
      {view === "money" && <Money />}
      {view === "statements" && <Statements />}
      {view === "bundle" && <BundleView state={state} toggle={(id) => setIncluded(toggled(included, id))} remove={(ids) => setIncluded(new Set([...included].filter((x) => !ids.includes(x))))} />}
      {view === "law" && <Library ready={seed.status === "ready"} />}
      <div hidden={view !== "assistant"}>
        <Assistant env={env} state={state} ready={seed.status === "ready"} ask={ask} clearAsk={() => setAsk(null)} log={log} addLog={(e) => setLog((l) => [...l, e])} goReview={() => setView("review")} />
      </div>
      {view === "review" && <Review download={downloadPack} />}
    </div>
  );
}

// ---------------------------------------------------------------- overview

function Tile({ label, value, note, onClick }: { label: string; value: string; note: string; onClick: () => void }) {
  return (
    <button onClick={onClick} className="card text-left transition-colors hover:border-gray-400 dark:hover:border-faint">
      <div className="text-xs text-gray-500 dark:text-muted">{label}</div>
      <div className="mt-1 text-2xl font-semibold tabular-nums text-black dark:text-ink">{value}</div>
      <div className="mt-1 text-xs text-gray-500 dark:text-muted">{note}</div>
    </button>
  );
}

function Overview({ state, go, ask }: { state: CaseState; go: (v: View) => void; ask: (q: string) => void }) {
  const list = deadlines(state.type, state.hearing);
  const open = list.filter((d) => !state.done.has(d.id));
  const next = open.find((d) => d.due >= state.today);
  const late = open.filter((d) => d.due < state.today).length;
  const money = schedule();
  const findings = checkStatements();
  const issues = buildBundle(state.included, state.type).checks.filter((c) => c.level !== "pass");
  const left = daysBetween(state.today, state.hearing);
  return (
    <div className="space-y-4">
      <section className="card">
        <h3 className="text-lg font-semibold text-black dark:text-ink">{CASE.name}</h3>
        <p className={`mt-1 ${body}`}>
          Money case on divorce. You are {CASE.you}, the applicant. Neither of you has a lawyer. {CASE.child}.
        </p>
        <p className={`mt-2 ${body}`}>
          <span className={strong}>{HEARINGS.find((h) => h.id === state.type)!.label}:</span> {longDate(state.hearing)}
          {left >= 0 ? `, in ${left} days` : ", now past"}. Demo date: {longDate(state.today)}.
        </p>
      </section>

      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <Tile label="Tasks done" value={`${list.length - open.length} of ${list.length}`} note={late ? `${late} overdue` : next ? `Next: ${longDate(next.due)}` : "Nothing left to file"} onClick={() => go("deadlines")} />
        <Tile label="Assets with evidence" value={pounds(Math.round(money.total))} note={`${money.open.length} items not counted yet`} onClick={() => go("money")} />
        <Tile label="Statement points to ask about" value={String(findings.length)} note={`${STATEMENTS.length} of 12 months received`} onClick={() => go("statements")} />
        <Tile label="Bundle problems" value={String(issues.length)} note={issues.length ? "Fix before you file" : "Ready to agree"} onClick={() => go("bundle")} />
      </div>

      <div className="grid gap-4 lg:grid-cols-2">
        <Card title="Do these next">
          <ol className={`space-y-2 ${body}`}>
            {open.slice(0, 5).map((d) => {
              const s = STATUS[statusOf(d, state.today, state.done)];
              return (
                <li key={d.id} className="flex flex-wrap justify-between gap-x-3">
                  <span className={strong}>{d.what}</span>
                  <span>
                    {longDate(d.due)} <span className={s.cls}>{s.label}</span>
                  </span>
                </li>
              );
            })}
            {!open.length && <li>Everything on the list is done.</li>}
          </ol>
        </Card>
        <Card title="Ask the assistant">
          <div className="flex flex-col items-start gap-2">
            {STARTERS.slice(0, 4).map((q) => (
              <button key={q} className="btn-secondary max-w-full text-left" onClick={() => ask(q)}>
                {q}
              </button>
            ))}
          </div>
        </Card>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------- deadlines

function Deadlines({ state, setType, setHearing, setToday, toggle }: { state: CaseState; setType: (t: HearingType) => void; setHearing: (d: string) => void; setToday: (d: string) => void; toggle: (id: string) => void }) {
  const valid = (d: string) => d >= FIRST_HEARING && d <= LAST_HEARING;
  return (
    <Card title="Filing dates" note="Worked out from the hearing date using the court rules, including weekends and bank holidays. An order from your judge always comes first.">
      <div className="mb-4 flex flex-wrap gap-4 text-sm">
        <label className="space-y-1">
          <span className="block text-xs text-gray-500 dark:text-muted">Hearing</span>
          <select className="input !w-auto" value={state.type} onChange={(e) => setType(e.target.value as HearingType)}>
            {HEARINGS.map((h) => (
              <option key={h.id} value={h.id}>
                {h.label}
              </option>
            ))}
          </select>
        </label>
        <label className="space-y-1">
          <span className="block text-xs text-gray-500 dark:text-muted">Hearing date</span>
          <input type="date" className="input !w-auto" min={FIRST_HEARING} max={LAST_HEARING} value={state.hearing} onChange={(e) => valid(e.target.value) && setHearing(e.target.value)} />
        </label>
        <label className="space-y-1">
          <span className="block text-xs text-gray-500 dark:text-muted">Demo date (today)</span>
          <input type="date" className="input !w-auto" min="2026-12-01" max={LAST_HEARING} value={state.today} onChange={(e) => e.target.value && setToday(e.target.value)} />
        </label>
      </div>
      <div className="overflow-x-auto">
        <table className="w-full min-w-[40rem] text-sm">
          <thead>
            <tr>
              <th className={th}>Done</th>
              <th className={th}>What</th>
              <th className={th}>Do it by</th>
              <th className={th}>Status</th>
              <th className={th}>Rule</th>
            </tr>
          </thead>
          <tbody className="text-gray-700 dark:text-muted">
            {deadlines(state.type, state.hearing).map((d) => {
              const s = STATUS[statusOf(d, state.today, state.done)];
              const law = LAW.find((l) => l.id === d.law)!;
              return (
                <tr key={d.id} className={row}>
                  <td className={td}>
                    <input type="checkbox" className="h-4 w-4" checked={state.done.has(d.id)} onChange={() => toggle(d.id)} aria-label={`Done: ${d.what}`} />
                  </td>
                  <td className={td}>
                    <div className={strong}>{d.what}</div>
                    {d.note && <div className="mt-0.5 text-xs">{d.note}</div>}
                  </td>
                  <td className={`${td} whitespace-nowrap`}>
                    {longDate(d.due)}
                    {d.time && `, ${d.time}`}
                  </td>
                  <td className={`${td} whitespace-nowrap ${s.cls}`}>{s.label}</td>
                  <td className={td}>
                    {d.rule}
                    <div className="text-xs">
                      <Link href={law.url}>{law.ref}</Link>
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </Card>
  );
}

// ---------------------------------------------------------------- money

function Money() {
  const s = schedule();
  const [pct, setPct] = useState(50);
  const x = scenario(pct);
  const result: [string, string, string][] = [
    ["Keeps in own name", pounds(s.alex), pounds(s.sam)],
    ["From selling the home", pounds(x.alexFromHome), pounds(x.samFromHome)],
    ...(x.samPaysAlex ? [["Payment between them", x.samPaysAlex > 0 ? `+${pounds(x.samPaysAlex)}` : `−${pounds(-x.samPaysAlex)}`, x.samPaysAlex > 0 ? `−${pounds(x.samPaysAlex)}` : `+${pounds(-x.samPaysAlex)}`] as [string, string, string]] : []),
    ["Total", pounds(x.alexTotal), pounds(x.samTotal)],
  ];
  return (
    <div className="space-y-4">
      <Card title="Assets, debts and pensions" note="Every figure has an evidence grade. Items graded D or E are listed but not counted until there is something to support them.">
        <div className="overflow-x-auto">
          <table className="w-full min-w-[42rem] text-sm">
            <thead>
              <tr>
                <th className={th}>Item</th>
                <th className={th}>Whose</th>
                <th className={`${th} !text-right`}>Value</th>
                <th className={th}>Evidence</th>
              </tr>
            </thead>
            <tbody className="text-gray-700 dark:text-muted">
              {s.rows.map((a) => (
                <tr key={a.id} className={row}>
                  <td className={td}>
                    <div className={strong}>{a.label}</div>
                    {a.note && <div className="mt-0.5 max-w-md text-xs">{a.note}</div>}
                  </td>
                  <td className={td}>{a.owner}</td>
                  <td className={`${td} whitespace-nowrap text-right tabular-nums`}>
                    {a.value === null ? "Not known" : pounds(a.value)}
                    {!counted(a) && <div className="text-xs text-warn">Not counted</div>}
                  </td>
                  <td className={td}>
                    <span className={`mr-1.5 font-semibold ${counted(a) ? "text-ok" : "text-warn"}`}>{a.grade}</span>
                    {a.evidence}
                  </td>
                </tr>
              ))}
            </tbody>
            <tfoot>
              <tr className={`${row} ${strong}`}>
                <td className={td} colSpan={2}>
                  Counted total, without pensions
                </td>
                <td className={`${td} text-right tabular-nums`}>{pounds(s.total)}</td>
                <td className={td}>
                  Pensions: {pounds(s.pensions.alex)} and {pounds(s.pensions.sam)}
                </td>
              </tr>
            </tfoot>
          </table>
        </div>
        <p className="mt-3 text-xs text-gray-500 dark:text-muted">
          {Object.entries(GRADES)
            .map(([g, t]) => `${g}: ${t.toLowerCase()}`)
            .join(". ")}
          .
        </p>
        <p className={`mt-3 ${body}`}>
          {s.total < EXPRESS_LIMIT ? "This is under £250,000, so ask your court about the quicker express route." : "This is over £250,000, so the case follows the standard route and not the express pilot."}
        </p>
      </Card>

      <Card title="Try a split" note="This is arithmetic, not a prediction. A court has no formula, and pensions are left out because they can't be compared pound for pound with cash.">
        <label className="block text-sm">
          <span className={strong}>
            Alex {pct}%, Sam {100 - pct}%
          </span>
          <input type="range" min={0} max={100} step={5} value={pct} onChange={(e) => setPct(Number(e.target.value))} className="mt-2 block w-full max-w-md" aria-label="Alex's share in percent" />
        </label>
        <table className="mt-4 w-full max-w-xl text-sm">
          <thead>
            <tr>
              <th className={th}>If the home is sold</th>
              <th className={`${th} !text-right`}>Alex</th>
              <th className={`${th} !text-right`}>Sam</th>
            </tr>
          </thead>
          <tbody className="text-gray-700 dark:text-muted">
            {result.map(([l, a, b]) => (
              <tr key={l} className={`${row} ${l === "Total" ? strong : ""}`}>
                <td className={td}>{l}</td>
                <td className={`${td} text-right tabular-nums`}>{a}</td>
                <td className={`${td} text-right tabular-nums`}>{b}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </Card>
    </div>
  );
}

// ---------------------------------------------------------------- statements

function Statements() {
  const findings = checkStatements();
  return (
    <div className="space-y-4">
      <Card title="Points to ask about" note={`Checks on ${STATEMENT_ACCOUNT.name}. A gap is a reason to ask a question. It does not show that anyone did anything wrong.`}>
        <ul className="space-y-3 text-sm">
          {findings.map((f) => (
            <li key={f.id} className="border-l-2 border-warn pl-3">
              <div className={strong}>{f.text}</div>
              <div className="mt-1 text-gray-700 dark:text-muted">Ask: {f.question}</div>
            </li>
          ))}
        </ul>
        <button className="btn-secondary mt-4" onClick={() => save("questionnaire-demo.txt", questionnaire().map((q, i) => `${i + 1}. ${q}`).join("\r\n\r\n"), "text/plain")}>
          Download draft questionnaire
        </button>
        <p className="mt-2 text-xs text-gray-500 dark:text-muted">Read each question and change anything you disagree with before you use it. The limit is 4 pages.</p>
      </Card>
      <Card title="What was checked">
        <div className="overflow-x-auto">
          <table className="w-full min-w-[34rem] text-sm">
            <thead>
              <tr>
                <th className={th}>Month</th>
                <th className={`${th} !text-right`}>Opening</th>
                <th className={`${th} !text-right`}>In</th>
                <th className={`${th} !text-right`}>Out</th>
                <th className={`${th} !text-right`}>Closing</th>
                <th className={th}>Adds up</th>
              </tr>
            </thead>
            <tbody className="text-gray-700 dark:text-muted">
              {STATEMENTS.map((s) => {
                const sum = (sign: 1 | -1) => s.txns.filter((t) => t.pence * sign > 0).reduce((n, t) => n + t.pence * sign, 0);
                const ok = s.opening + sum(1) - sum(-1) === s.closing;
                return (
                  <tr key={s.month} className={row}>
                    <td className={td}>{monthName(s.month)}</td>
                    {[s.opening, sum(1), sum(-1), s.closing].map((n, i) => (
                      <td key={i} className={`${td} text-right tabular-nums`}>
                        {pounds(n / 100)}
                      </td>
                    ))}
                    <td className={`${td} ${ok ? "text-ok" : "text-warn"}`}>{ok ? "Yes" : "No"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </Card>
    </div>
  );
}

// ---------------------------------------------------------------- bundle

function BundleView({ state, toggle, remove }: { state: CaseState; toggle: (id: string) => void; remove: (ids: string[]) => void }) {
  const b = buildBundle(state.included, state.type);
  const pages = new Map([...b.preliminary, ...b.index].map((e) => [e.doc.id, e]));
  const mark = { pass: ["OK", "text-ok"], warn: ["Check", "text-warn"], fail: ["Fix", "text-bad"] } as const;
  return (
    <div className="grid items-start gap-4 lg:grid-cols-2">
      <Card title="Checks against the court's bundle rules">
        <ul className="space-y-3 text-sm">
          {b.checks.map((c) => (
            <li key={c.id} className="flex gap-3">
              <span className={`w-11 shrink-0 font-semibold ${mark[c.level][1]}`}>{mark[c.level][0]}</span>
              <span className="text-gray-700 dark:text-muted">
                {c.text}
                {(c.id === "wp" || c.id === "left-out") && c.docs.length > 0 && (
                  <button className="ml-2 text-accent underline underline-offset-2" onClick={() => remove(c.docs)}>
                    Take out
                  </button>
                )}
              </span>
            </li>
          ))}
        </ul>
        <p className="mt-4 text-xs text-gray-500 dark:text-muted">
          Source: <Link href={LAW.find((l) => l.id === "l10")!.url}>PD27A</Link>. If you have no lawyer and the other side does, their lawyer normally prepares the bundle, so check that first.
        </p>
      </Card>
      <Card title="Documents and page numbers" note="Preliminary documents are numbered on their own.">
        {SECTIONS.map((sec) => (
          <div key={sec} className="mb-4">
            <div className="text-xs font-medium text-gray-500 dark:text-muted">{sec}</div>
            {inBundleOrder(DOCS).filter((d) => d.section === sec).map((d) => {
              const e = pages.get(d.id);
              return (
                <label key={d.id} className={`flex items-start gap-3 py-2 text-sm ${row}`}>
                  <input type="checkbox" className="mt-0.5 h-4 w-4" checked={!!e} onChange={() => toggle(d.id)} />
                  <span className={`flex-1 ${e ? strong : "text-gray-500 dark:text-muted"}`}>{d.title}</span>
                  <span className="shrink-0 tabular-nums text-gray-500 dark:text-muted">{e ? `${sec === "Preliminary" ? "P" : ""}${e.from}–${e.to}` : `${d.pages} pages, out`}</span>
                </label>
              );
            })}
          </div>
        ))}
        <button className="btn-secondary" onClick={() => save("bundle-index-demo.csv", bundleCsv(b), "text/csv")}>
          Download index
        </button>
      </Card>
    </div>
  );
}

// ---------------------------------------------------------------- law library

function Library({ ready }: { ready: boolean }) {
  const [q, setQ] = useState("");
  const [ids, setIds] = useState<string[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const search = async () => {
    if (!q.trim()) return setIds(null);
    setBusy(true);
    setError(null);
    try {
      const r = await api.sql(searchSql("law", q.trim()));
      setIds(r.rows.slice(0, 5).map((x) => String(flatFields(x.fields).ref)));
    } catch (e) {
      setError((e as Error).message);
    } finally {
      setBusy(false);
    }
  };
  const shown = ids ? ids.map((id) => LAW.find((l) => l.id === id)).filter((l) => l !== undefined) : LAW;
  return (
    <Card title="Law library" note={`Short summaries written for this demo and checked against the linked pages on ${LAW_CHECKED}. Read the original before you rely on it.`}>
      <form
        className="mb-4 flex gap-2"
        onSubmit={(e) => {
          e.preventDefault();
          void search();
        }}
      >
        <input className="input" value={q} onChange={(e) => setQ(e.target.value)} placeholder="Search by meaning, for example: who pays the lawyers?" aria-label="Search the law library" />
        <button className="btn" disabled={!ready || busy}>
          {busy ? "Searching" : "Search"}
        </button>
        {ids && (
          <button
            type="button"
            className="btn-secondary shrink-0"
            onClick={() => {
              setIds(null);
              setQ("");
            }}
          >
            Show all
          </button>
        )}
      </form>
      {error && <Banner kind="bad">Search failed: {error}</Banner>}
      <ul>
        {shown.map((l) => (
          <li key={l.id} className={`py-3 text-sm ${row}`}>
            <div className={strong}>{l.title}</div>
            <p className="mt-1 max-w-3xl text-gray-700 dark:text-muted">{l.text}</p>
            <div className="mt-1 text-xs">
              <Link href={l.url}>{l.ref}</Link>
              {!l.checked && <span className="ml-2 text-warn">Not checked: the official page was unavailable</span>}
            </div>
          </li>
        ))}
      </ul>
    </Card>
  );
}

// ---------------------------------------------------------------- assistant

const STARTERS = [
  "What do I need to do next, and by when?",
  "What do the bank statements show, and what should I ask?",
  "What are the weak points in my case?",
  "Can I put our WhatsApp messages in the bundle?",
  "Does the divorce end money claims?",
  "How much will I get?",
];

interface Step {
  label: string;
  detail: string;
  ms?: number;
}

interface Turn {
  question: string;
  steps: Step[];
  sources: Source[];
  gate?: Gate;
  answer?: Checked;
  model?: string;
  /** The provider that answered when the chosen one failed. */
  fallback?: string;
  rewritten?: boolean;
  error?: string;
  busy: boolean;
}

/** Where a model runs, in words the reader can act on. */
function modelNote(m?: AiModelInfo): string {
  if (!m) return "No AI model is connected to this server.";
  if (m.is_mock) return "This is a test stub, not an AI model. Connect a real model to get useful answers.";
  if (m.provider === "bedrock") return `Amazon Bedrock. Your question is processed ${m.display_name.split(", ").pop()}. If Bedrock fails, this server's default model answers and the page says so.`;
  if (["openai", "anthropic", "gemini"].includes(m.provider)) return "This model runs at an outside AI company.";
  return "This model runs on a server that the operator of this site has set up.";
}

function Assistant({ env, state, ready, ask, clearAsk, log, addLog, goReview }: { env: ReturnType<typeof useLabEnv>; state: CaseState; ready: boolean; ask: string | null; clearAsk: () => void; log: LogEntry[]; addLog: (e: LogEntry) => void; goReview: () => void }) {
  const [provider, setProvider] = useState<string | undefined>();
  const [q, setQ] = useState("");
  const [turns, setTurns] = useState<Turn[]>([]);
  const chosen = provider ?? env?.defaultProvider;
  const model = env?.models.find((m) => m.provider === chosen);
  const hasBedrock = env?.models.some((m) => m.provider === "bedrock");
  const busy = turns.some((t) => t.busy);

  const run = async (question: string, skipSafety = false) => {
    const at = turns.length;
    const turn: Turn = { question, steps: [], sources: [], busy: true };
    const show = () => setTurns((all) => [...all.slice(0, at), { ...turn, steps: [...turn.steps] }, ...all.slice(at + 1)]);
    const record = (used: string, result: string) => addLog({ at: new Date().toLocaleString("en-GB"), question, model: used, result });
    setQ("");
    const stop = gate(question);
    if (stop && !(skipSafety && stop.kind === "danger")) {
      Object.assign(turn, { gate: stop, busy: false });
      show();
      // Nothing about someone's safety goes in a log they may hand to others.
      if (stop.kind === "refuse") record("None", "Declined before any AI was asked");
      return;
    }
    show();
    const chat = async (p: { system: string; user: string }, max: number) => {
      const r = await api.aiChat({ provider, system: p.system, message: p.user, temperature: 0.1, max_tokens: max });
      turn.model = r.fallback_used ? `${r.fallback_used} (${r.provider} failed)` : `${r.provider}: ${r.model}`;
      turn.fallback = r.fallback_used ?? undefined;
      return r.answer;
    };
    const step = async <T,>(label: string, work: () => Promise<{ detail: string; value: T }>): Promise<T> => {
      const t0 = performance.now();
      const { detail, value } = await work();
      turn.steps.push({ label, detail, ms: Math.round(performance.now() - t0) });
      show();
      return value;
    };
    try {
      const plan = await step("Choose tools", async () => {
        const value = readPlan(await chat(planPrompt(question), 200), question);
        return { value, detail: `${value.byModel ? "The model chose, and the page added the searches" : "The model's choice could not be read, so the page chose"}: ${value.tools.map((t) => TOOLS[t]).join("; ")}` };
      });
      const code: Tool[] = plan.tools.filter((t) => t !== "search_law" && t !== "search_case");
      for (const t of code) {
        turn.sources.push(...runTool(t, state));
        turn.steps.push({ label: "Run a check", detail: TOOLS[t] });
      }
      await Promise.all(
        (["law", "case"] as const).map((kind) =>
          step(kind === "law" ? "Search the law library" : "Search the case file", async () => {
            const sql = searchSql(kind, plan.search);
            const hits = (await api.sql(sql)).rows.slice(0, 4).map((r) => flatFields(r.fields));
            turn.sources.push(...hits.map((f) => ({ title: kind === "law" ? `${f.title} (${f.source})` : String(f.title), text: String(f.text), url: f.url ? String(f.url) : undefined })));
            return { value: null, detail: `${hits.length} results from NebulaDB\n${sql}` };
          })
        )
      );
      const prompt = answerPrompt(question, turn.sources, state);
      const draft = await step("Write the answer", async () => ({ value: await chat(prompt, 700), detail: `${turn.sources.length} numbered sources` }));
      let checked = checkAnswer(draft, turn.sources);
      if (checked.removed.length) {
        const second = await step("Check, then rewrite", async () => ({ value: checkAnswer(await chat(rewritePrompt(prompt, draft, checked.removed), 700), turn.sources), detail: checked.removed.map((r) => `"${r.text}": ${r.why}`).join("\n") }));
        // Keep whichever version has more sentences that pass.
        if (second.sentences.length >= checked.sentences.length) checked = second;
        turn.rewritten = true;
      }
      turn.answer = checked;
      record(turn.model ?? "Unknown", `${checked.sentences.length} sentences kept, ${checked.removed.length} removed`);
    } catch (e) {
      turn.error = (e as Error).message;
      record(turn.model ?? chosen ?? "Unknown", "Failed");
    }
    turn.busy = false;
    show();
  };

  useEffect(() => {
    if (ask && ready && env && !busy) {
      clearAsk();
      void run(ask);
    }
  }, [ask, ready, env, busy]); // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <div className="space-y-4">
      <Card title="AI assistant" note="It searches the case file and the law library, runs the page's own checks, then answers with sources. Sentences without a matching source are removed.">
        <div className="[&_label]:max-w-full [&_select]:min-w-0 [&_select]:max-w-full">
          <ModelPicker env={env} value={provider} onChange={setProvider} label="AI model" />
        </div>
        {env && (
          <p className="mt-2 text-xs text-gray-500 dark:text-muted">
            {modelNote(model)}
            {!hasBedrock && " Amazon Bedrock is supported, but no key is set on this server."}
          </p>
        )}
        <form
          className="mt-3 flex gap-2"
          onSubmit={(e) => {
            e.preventDefault();
            if (q.trim() && !busy) void run(q.trim());
          }}
        >
          <input className="input" value={q} maxLength={400} onChange={(e) => setQ(e.target.value)} placeholder="Ask about this demo case" aria-label="Your question" />
          <button className="btn" disabled={busy || !ready || !q.trim()}>
            {busy ? "Working" : "Ask"}
          </button>
        </form>
        <div className="mt-3 flex flex-wrap gap-2">
          {STARTERS.map((s) => (
            <button key={s} className="btn-secondary !text-xs" disabled={busy || !ready} onClick={() => void run(s)}>
              {s}
            </button>
          ))}
        </div>
      </Card>

      {[...turns].reverse().map((t, i) => (
        <TurnCard key={turns.length - i} turn={t} busy={busy} goReview={goReview} carryOn={() => void run(t.question, true)} />
      ))}

      {log.length > 0 && (
        <Card title="Record of AI use" note="The judges' guidance says to keep one. It stays in this browser tab, goes in your review pack, and is gone when you close the page.">
          <ul className={`space-y-1 ${body}`}>
            {log.map((l, i) => (
              <li key={i}>
                {l.at}: &ldquo;{l.question}&rdquo; {l.model}. {l.result}.
              </li>
            ))}
          </ul>
        </Card>
      )}
    </div>
  );
}

function TurnCard({ turn: t, busy, goReview, carryOn }: { turn: Turn; busy: boolean; goReview: () => void; carryOn: () => void }) {
  const cited = [...new Set(t.answer?.sentences.flatMap((s) => s.cites) ?? [])].sort((a, b) => a - b);
  return (
    <section className={`card ${t.gate?.kind === "danger" || t.gate?.kind === "urgent" ? "!border-bad" : ""}`} aria-live="polite">
      <h3 className={strong}>{t.question}</h3>
      {t.gate && (
        <div className="mt-3 space-y-3">
          <div className="text-base font-semibold text-black dark:text-ink">{t.gate.title}</div>
          <p className="text-sm text-gray-700 dark:text-muted">{t.gate.text}</p>
          {t.gate.kind === "danger" ? (
            <button className="btn-secondary" disabled={busy} onClick={carryOn}>
              Nobody is in danger, answer my question
            </button>
          ) : (
            <button className="btn-secondary" onClick={goReview}>
              Find a solicitor or barrister
            </button>
          )}
        </div>
      )}
      {t.busy && <p className={`mt-3 ${body}`}>{t.steps.length ? `Done: ${t.steps[t.steps.length - 1].label.toLowerCase()}. Working on the next step.` : "Choosing what to look at."}</p>}
      {t.error && <div className="mt-3"><Banner kind="bad">The assistant could not answer: {t.error}</Banner></div>}
      {t.answer && (
        <div className="mt-3 space-y-3">
          {t.answer.sentences.length ? (
            <p className="max-w-3xl text-sm leading-relaxed text-black dark:text-ink">
              {t.answer.sentences.map((s, i) => (
                <span key={i}>
                  {s.text}
                  {s.cites.length > 0 && <sup className="ml-0.5 text-accent">[{s.cites.join(", ")}]</sup>}{" "}
                </span>
              ))}
            </p>
          ) : (
            <p className={body}>Nothing in the answer matched a source, so it is not shown. Try asking in a different way.</p>
          )}
          {t.fallback && <Banner kind="warn">The model you chose did not respond, so another one answered: {t.fallback}.</Banner>}
          {t.answer.removed.length > 0 && (
            <details className="text-xs text-gray-500 dark:text-muted">
              <summary className="cursor-pointer">{t.answer.removed.length === 1 ? "1 sentence was" : `${t.answer.removed.length} sentences were`} removed by the checks</summary>
              <ul className="mt-1 list-disc pl-5">
                {t.answer.removed.map((r, i) => (
                  <li key={i}>
                    {r.text} Removed because {r.why}.
                  </li>
                ))}
              </ul>
            </details>
          )}
          {cited.length > 0 && (
            <ol className="space-y-1 text-xs text-gray-600 dark:text-muted">
              {cited.map((n) => {
                const s = t.sources[n - 1];
                return (
                  <li key={n}>
                    [{n}] {s.url ? <Link href={s.url}>{s.title}</Link> : s.title}
                  </li>
                );
              })}
            </ol>
          )}
          <p className="text-xs text-gray-500 dark:text-muted">
            Written by {t.model}. Check it before you use it, or{" "}
            <button className="text-accent underline underline-offset-2" onClick={goReview}>
              ask a lawyer to look
            </button>
            .
          </p>
        </div>
      )}
      {t.steps.length > 0 && (
        <details className="mt-3 text-xs text-gray-500 dark:text-muted">
          <summary className="cursor-pointer">How it worked this out</summary>
          <ol className="mt-2 space-y-2">
            {t.steps.map((s, i) => (
              <li key={i}>
                <span className={strong}>{s.label}</span>
                {s.ms !== undefined && ` (${s.ms} ms)`}
                <pre className="mt-0.5 whitespace-pre-wrap font-sans">{s.detail}</pre>
              </li>
            ))}
          </ol>
        </details>
      )}
    </section>
  );
}

// ---------------------------------------------------------------- lawyer review

function Review({ download }: { download: () => void }) {
  return (
    <div className="grid items-start gap-4 lg:grid-cols-2">
      <Card title="Get your case checked" note="Your choice, at any stage. It is most worth doing before you sign a consent order, accept a clean break, share a pension or transfer a home.">
        <button className="btn" onClick={download}>
          Download review pack
        </button>
        <p className={`mt-3 ${body}`}>One file with the assets, evidence, deadlines, open points, bundle checks and your record of AI use. You send it yourself. This page does not send it to anyone.</p>
        <div className={`mt-4 ${strong} text-sm`}>Questions to ask them</div>
        <ul className={`mt-2 list-disc space-y-1 pl-5 ${body}`}>
          {lawyerQuestions().map((q) => (
            <li key={q}>{q}</li>
          ))}
        </ul>
      </Card>
      <Card title="Where to find someone" note="Ask for a fixed price in writing before you start.">
        <ul>
          {REVIEW_LINKS.map((l) => (
            <li key={l.url} className={`py-3 text-sm ${row}`}>
              <Link href={l.url}>{l.label}</Link>
              <span className="text-gray-500 dark:text-muted">, {l.by}</span>
              <p className="mt-0.5 text-gray-700 dark:text-muted">{l.note}</p>
            </li>
          ))}
        </ul>
      </Card>
    </div>
  );
}
