import { useState } from "react";
import {
  caseBundle, caseName, checkAccount, counted, dues, EXPRESS_LIMIT, findings, lawyerQuestions, nameOf, parseBankCsv, questionnaire, reviewPack, scenario, schedule,
} from "../../core/case.ts";
import { LAW, REVIEW_LINKS } from "../../core/law.ts";
import { bundleCsv, daysBetween, deadlines, FIRST_HEARING, GRADES, HEARINGS, LAST_HEARING, longDate, monthName, pounds, SECTIONS as BUNDLE_SECTIONS, inBundleOrder, type HearingType } from "../../core/rules.ts";
import { ASSET_KINDS, DOC_KINDS, type Asset, type Case, type CaseDoc, type Grade, type LogEntry, type Party } from "../../core/types.ts";
import { api, type Ai } from "./api.ts";
import { Assistant } from "./Assistant.tsx";
import type { Edit } from "./main.tsx";
import { Card, Dialog, Field, form, money, newId, Pill, save } from "./ui.tsx";

export const SECTIONS = [
  { id: "overview", label: "Overview" },
  { id: "dates", label: "Dates and tasks" },
  { id: "money", label: "Money" },
  { id: "statements", label: "Bank statements" },
  { id: "documents", label: "Documents" },
  { id: "bundle", label: "Court bundle" },
  { id: "assistant", label: "Assistant" },
  { id: "review", label: "Lawyer review" },
] as const;
export type SectionId = (typeof SECTIONS)[number]["id"];

export interface Props {
  c: Case;
  section: SectionId;
  today: string;
  edit: Edit;
  ai: Ai;
  setAi: (a: Ai) => void;
  flush: () => Promise<void>;
  addLog: (l: LogEntry) => void;
  remove: () => void;
}
type Part = { c: Case; today: string; change: (f: (c: Case) => void) => void };

const BLURB: Partial<Record<SectionId, string>> = {
  dates: "Court dates are worked out from the hearing date. An order from the judge always comes first.",
  money: "Every figure has an evidence grade. Items graded D or E are listed but not counted.",
  documents: "Documents you add are stored in NebulaDB, so the assistant can search them.",
  bundle: "Checked against the court's rules for bundles in money cases.",
};

export function CaseView(p: Props) {
  const { c, section, today } = p;
  const part: Part = { c, today, change: (f) => p.edit(c.id, f) };
  const left = daysBetween(today, c.hearing);
  const [question, setQuestion] = useState("");
  const ask = (q: string) => {
    setQuestion(q);
    window.location.hash = `/case/${c.id}/assistant`;
  };
  return (
    <>
      <div className="title">
        <div>
          <h1>{caseName(c)}</h1>
          <p className="muted">
            {HEARINGS.find((h) => h.id === c.stage)!.label}, {longDate(c.hearing)}
            {left >= 0 ? `, in ${left} ${left === 1 ? "day" : "days"}` : ", now past"}
            {c.sample ? ". Invented case" : ""}
          </p>
        </div>
        <label className="inline only-small">
          Section
          <select value={section} onChange={(e) => (window.location.hash = `/case/${c.id}/${e.target.value}`)}>
            {SECTIONS.map((s) => (
              <option key={s.id} value={s.id}>
                {s.label}
              </option>
            ))}
          </select>
        </label>
      </div>
      {section !== "review" && (
        <p className="offer">
          A solicitor or barrister can check this case at any stage. It&apos;s optional. <a href={`#/case/${c.id}/review`}>See the options</a>
        </p>
      )}
      {BLURB[section] && <p className="blurb">{BLURB[section]}</p>}
      {section === "overview" && <Overview {...part} ask={ask} remove={p.remove} />}
      {section === "dates" && <Dates {...part} />}
      {section === "money" && <Money {...part} />}
      {section === "statements" && <Statements {...part} />}
      {section === "documents" && <Documents {...part} flush={p.flush} />}
      {section === "bundle" && <Bundle {...part} />}
      {/* Kept in the page, so an answer is not lost by looking at another section. */}
      <div hidden={section !== "assistant"}>
        <Assistant c={c} ai={p.ai} setAi={p.setAi} flush={p.flush} addLog={p.addLog} question={question} clear={() => setQuestion("")} />
      </div>
      {section === "review" && <Review {...part} />}
    </>
  );
}

// ---------------------------------------------------------------- overview

function Overview({ c, today, change, ask, remove }: Part & { ask: (q: string) => void; remove: () => void }) {
  const d = dues(c, today);
  const open = d.filter((x) => x.status !== "done");
  const s = schedule(c);
  const issues = caseBundle(c).checks.filter((k) => k.level !== "pass").length;
  const [editing, setEditing] = useState(false);
  const to = (x: SectionId) => `#/case/${c.id}/${x}`;
  return (
    <>
      <div className="figures links">
        <a href={to("dates")}>
          <span>Tasks done</span>
          <b>
            {d.length - open.length} of {d.length}
          </b>
        </a>
        <a href={to("money")}>
          <span>Assets with evidence</span>
          <b>{pounds(Math.round(s.total))}</b>
        </a>
        <a href={to("statements")}>
          <span>Points to ask about</span>
          <b>{findings(c).length}</b>
        </a>
        <a href={to("bundle")}>
          <span>Bundle problems</span>
          <b>{issues}</b>
        </a>
      </div>
      <div className="split">
        <Card title="Next steps" action={<a href={to("dates")}>All dates</a>}>
          <ul className="todo plain">
            {open.slice(0, 6).map((x) => (
              <li key={x.id}>
                <b>{x.what}</b>
                <div className="when">
                  {longDate(x.due)}
                  <Pill s={x.status} />
                </div>
              </li>
            ))}
            {!open.length && <li className="muted">Everything on the list is done.</li>}
          </ul>
        </Card>
        <div className="stack">
          <Card title="About this case" action={<button className="ghost" onClick={() => setEditing(true)}>Edit</button>}>
            <p>{c.summary || "No summary yet."}</p>
          </Card>
          <Card title="Ask the assistant">
            <div className="asks">
              {["What do I need to do next, and by when?", "What are the weak points in my case?", "Is the bundle ready to file?"].map((q) => (
                <button key={q} className="ghost" onClick={() => ask(q)}>
                  {q}
                </button>
              ))}
            </div>
          </Card>
        </div>
      </div>
      {editing && (
        <Dialog title="Edit the case" onClose={() => setEditing(false)}>
          <form
            className="grid"
            onSubmit={(e) => {
              const v = form(e);
              change((n) => void Object.assign(n, { client: v("client"), other: v("other"), summary: v("summary") }));
              setEditing(false);
            }}
          >
            <Field label="Your client">
              <input name="client" required maxLength={60} defaultValue={c.client} />
            </Field>
            <Field label="The other person">
              <input name="other" required maxLength={60} defaultValue={c.other} />
            </Field>
            <Field label="What is the case about?" wide>
              <textarea name="summary" rows={4} maxLength={600} defaultValue={c.summary} />
            </Field>
            <button>Save</button>
            <button type="button" className="ghost danger" onClick={remove}>
              Delete this case
            </button>
          </form>
        </Dialog>
      )}
    </>
  );
}

// ---------------------------------------------------------------- dates

function Dates({ c, today, change }: Part) {
  const rules = new Map(deadlines(c.stage, c.hearing).map((d) => [d.id, d]));
  const list = dues(c, today);
  return (
    <>
      <Card title="The hearing">
        <div className="grid">
          <Field label="Type of hearing">
            <select value={c.stage} onChange={(e) => change((n) => void (n.stage = e.target.value as HearingType))}>
              {HEARINGS.map((h) => (
                <option key={h.id} value={h.id}>
                  {h.label}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Hearing date">
            <input type="date" min={FIRST_HEARING} max={LAST_HEARING} value={c.hearing} onChange={(e) => e.target.value >= FIRST_HEARING && e.target.value <= LAST_HEARING && change((n) => void (n.hearing = e.target.value))} />
          </Field>
        </div>
      </Card>
      <Card title="Dates and tasks">
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Done</th>
                <th>What</th>
                <th>Do it by</th>
                <th>Status</th>
                <th>Where it comes from</th>
              </tr>
            </thead>
            <tbody>
              {list.map((d) => {
                const r = d.own ? undefined : rules.get(d.id);
                const law = r && LAW.find((l) => l.id === r.law);
                const on = d.status === "done";
                return (
                  <tr key={d.id} className={on ? "off" : ""}>
                    <td>
                      <input
                        type="checkbox"
                        checked={on}
                        aria-label={`Done: ${d.what}`}
                        onChange={() =>
                          change((n) => {
                            if (d.own) n.tasks.find((t) => t.id === d.id)!.done = !on;
                            else n.done = on ? n.done.filter((x) => x !== d.id) : [...n.done, d.id];
                          })
                        }
                      />
                    </td>
                    <td>
                      <b>{d.what}</b>
                      {r?.note && <small>{r.note}</small>}
                    </td>
                    <td className="nowrap">
                      {longDate(d.due)}
                      {r?.time && `, ${r.time}`}
                    </td>
                    <td>
                      <Pill s={d.status} />
                    </td>
                    <td>
                      {law ? (
                        <>
                          {r.rule}
                          <small>
                            <a href={law.url} target="_blank" rel="noreferrer">
                              {law.ref}
                            </a>
                          </small>
                        </>
                      ) : (
                        <>
                          Your own task
                          <small>
                            <button className="link" onClick={() => change((n) => void (n.tasks = n.tasks.filter((t) => t.id !== d.id)))}>
                              Delete<span className="sr"> {d.what}</span>
                            </button>
                          </small>
                        </>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </Card>
      <Card title="Add a task">
        <form
          className="line"
          onSubmit={(e) => {
            const v = form(e);
            change((n) => void n.tasks.push({ id: newId(), text: v("text"), due: v("due"), done: false }));
            e.currentTarget.reset();
          }}
        >
          <Field label="Task">
            <input name="text" required maxLength={200} placeholder="Ask the bank for the September statement" />
          </Field>
          <Field label="Do it by">
            <input name="due" type="date" required defaultValue={today} />
          </Field>
          <button>Add task</button>
        </form>
      </Card>
    </>
  );
}

// ---------------------------------------------------------------- money

function Money({ c, change }: Part) {
  const s = schedule(c);
  const [pct, setPct] = useState(50);
  const [editing, setEditing] = useState<Asset | "new" | "home" | null>(null);
  const x = scenario(c, pct);
  const a = editing && typeof editing === "object" ? editing : null;
  const signed = (n: number) => (n < 0 ? `−${pounds(-n)}` : `+${pounds(n)}`);
  return (
    <>
      <Card
        title="Assets, debts and pensions"
        action={
          <div className="actions">
            <button className="ghost" onClick={() => setEditing("home")}>
              {c.home ? "Edit the home" : "Add a home"}
            </button>
            <button onClick={() => setEditing("new")}>Add an item</button>
          </div>
        }
      >
        {s.rows.length ? (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>Item</th>
                  <th>Whose</th>
                  <th className="num">Value</th>
                  <th>Evidence</th>
                  <th>
                    <span className="sr">Edit</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {s.rows.map((r) => (
                  <tr key={r.id}>
                    <td>
                      <b>{r.label}</b>
                      {r.note && <small>{r.note}</small>}
                    </td>
                    <td className="nowrap">{nameOf(c, r.owner)}</td>
                    <td className="num">
                      {r.value === null ? "Not known" : pounds(r.value)}
                      {!counted(r) && <small className="warn">Not counted</small>}
                    </td>
                    <td>
                      <span className={`grade ${counted(r) ? "ok" : "weak"}`} title={GRADES[r.grade]}>
                        {r.grade}
                      </span>{" "}
                      {r.evidence || GRADES[r.grade]}
                    </td>
                    <td>
                      <button className="link" onClick={() => setEditing(r.id === "home" ? "home" : r)}>
                        Edit<span className="sr"> {r.label}</span>
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
              <tfoot>
                <tr>
                  <td colSpan={2}>Counted total, without pensions</td>
                  <td className="num">{pounds(s.total)}</td>
                  <td colSpan={2}>
                    Pensions: {c.client} {pounds(s.pensions.client)}, {c.other} {pounds(s.pensions.other)}
                  </td>
                </tr>
              </tfoot>
            </table>
          </div>
        ) : (
          <p className="muted">Nothing here yet. Add the home first, then savings, debts and pensions.</p>
        )}
        <p className="muted small">
          {Object.entries(GRADES)
            .map(([g, t]) => `${g}: ${t.toLowerCase()}`)
            .join(". ")}
          .
        </p>
        {s.rows.length > 0 && <p>{s.total < EXPRESS_LIMIT ? "This is under £250,000. Ask the court whether the quicker express route applies." : "This is over £250,000, so the case follows the standard route and not the express pilot."}</p>}
      </Card>
      {s.rows.length > 0 && (
        <Card title="Try a split" note="This is arithmetic, not a prediction. A court has no formula. Pensions are left out because they can't be compared pound for pound with cash.">
          <label className="slider">
            <b>
              {c.client} {pct}%, {c.other} {100 - pct}%
            </b>
            <input type="range" min={0} max={100} step={5} value={pct} onChange={(e) => setPct(Number(e.target.value))} aria-label={`${c.client}'s share in percent`} />
          </label>
          <table className="tight">
            <thead>
              <tr>
                <th>{c.home ? "If the home is sold" : "Share"}</th>
                <th className="num">{c.client}</th>
                <th className="num">{c.other}</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td>In their own name</td>
                <td className="num">{pounds(s.client)}</td>
                <td className="num">{pounds(s.other)}</td>
              </tr>
              {s.joint !== 0 && (
                <tr>
                  <td>From joint assets and debts</td>
                  <td className="num">{pounds(x.clientJoint)}</td>
                  <td className="num">{pounds(x.otherJoint)}</td>
                </tr>
              )}
              {x.otherPays !== 0 && (
                <tr>
                  <td>Payment between them</td>
                  <td className="num">{signed(x.otherPays)}</td>
                  <td className="num">{signed(-x.otherPays)}</td>
                </tr>
              )}
            </tbody>
            <tfoot>
              <tr>
                <td>Total</td>
                <td className="num">{pounds(x.client)}</td>
                <td className="num">{pounds(x.other)}</td>
              </tr>
            </tfoot>
          </table>
        </Card>
      )}
      {(editing === "new" || a) && <AssetForm c={c} a={a} close={() => setEditing(null)} change={change} />}
      {editing === "home" && <HomeForm c={c} close={() => setEditing(null)} change={change} />}
    </>
  );
}

function AssetForm({ c, a, close, change }: { c: Case; a: Asset | null; close: () => void; change: Part["change"] }) {
  const [error, setError] = useState("");
  return (
    <Dialog title={a ? "Edit item" : "Add an item"} onClose={close}>
      <form
        className="grid"
        onSubmit={(e) => {
          const v = form(e);
          const value = money(v("value"));
          if (v("value") && value === null) return setError("Write the value as a number, for example 12,500.");
          const kind = v("kind") as Asset["kind"];
          const next: Asset = { id: a?.id ?? newId(), label: v("label"), owner: v("owner") as Party, kind, value: value === null ? null : kind === "debt" ? -Math.abs(value) : value, grade: v("grade") as Grade, evidence: v("evidence"), ...(v("note") ? { note: v("note") } : {}) };
          change((n) => void (n.assets = a ? n.assets.map((x) => (x.id === a.id ? next : x)) : [...n.assets, next]));
          close();
        }}
      >
        <Field label="Item" wide>
          <input name="label" required maxLength={80} defaultValue={a?.label} placeholder="Savings account ending 1234" />
        </Field>
        <Field label="Type">
          <select name="kind" defaultValue={a?.kind ?? "cash"}>
            {ASSET_KINDS.map((k) => (
              <option key={k} value={k}>
                {k[0].toUpperCase() + k.slice(1)}
              </option>
            ))}
          </select>
        </Field>
        <Field label="Whose">
          <select name="owner" defaultValue={a?.owner ?? "client"}>
            {(["client", "other", "joint"] as const).map((o) => (
              <option key={o} value={o}>
                {nameOf(c, o)}
              </option>
            ))}
          </select>
        </Field>
        <Field label="Value in pounds" hint="Leave empty if nobody knows yet.">
          <input name="value" inputMode="decimal" maxLength={16} defaultValue={a?.value === null || a?.value === undefined ? "" : Math.abs(a.value)} />
        </Field>
        <Field label="Evidence grade">
          <select name="grade" defaultValue={a?.grade ?? "B"}>
            {Object.entries(GRADES).map(([g, t]) => (
              <option key={g} value={g}>
                {g}: {t}
              </option>
            ))}
          </select>
        </Field>
        <Field label="What is the evidence?" wide>
          <input name="evidence" maxLength={160} defaultValue={a?.evidence} placeholder="Statement, 31 January 2027" />
        </Field>
        <Field label="Note" wide>
          <input name="note" maxLength={300} defaultValue={a?.note} />
        </Field>
        <p className="bad wide" role="alert">
          {error}
        </p>
        <button>{a ? "Save" : "Add item"}</button>
        {a && (
          <button type="button" className="ghost danger" onClick={() => (change((n) => void (n.assets = n.assets.filter((x) => x.id !== a.id))), close())}>
            Delete item
          </button>
        )}
      </form>
    </Dialog>
  );
}

function HomeForm({ c, close, change }: { c: Case; close: () => void; change: Part["change"] }) {
  const [error, setError] = useState("");
  return (
    <Dialog title="The family home" onClose={close}>
      <form
        className="grid"
        onSubmit={(e) => {
          const v = form(e);
          const values = ["a1", "a2", "a3"].map(v).filter(Boolean).map(money);
          const mortgage = money(v("mortgage") || "0");
          const cost = money(v("cost") || "0");
          if (!values.length || values.some((x) => x === null || x <= 0) || mortgage === null || mortgage < 0 || cost === null || cost < 0 || cost > 20) return setError("Write the values as numbers, for example 325,000. Sale costs go up to 20%.");
          change((n) => void (n.home = { appraisals: values as number[], mortgage, saleCostPct: cost }));
          close();
        }}
      >
        {[0, 1, 2].map((i) => (
          <Field key={i} label={`Estate agent ${i + 1}`}>
            <input name={`a${i + 1}`} inputMode="decimal" required={i === 0} defaultValue={c.home?.appraisals[i] ?? ""} />
          </Field>
        ))}
        <Field label="Mortgage left">
          <input name="mortgage" inputMode="decimal" defaultValue={c.home?.mortgage ?? ""} />
        </Field>
        <Field label="Sale costs, %">
          <input name="cost" inputMode="decimal" defaultValue={c.home?.saleCostPct ?? 2} />
        </Field>
        <p className="bad wide" role="alert">
          {error}
        </p>
        <button>Save</button>
        {c.home && (
          <button type="button" className="ghost danger" onClick={() => (change((n) => void (n.home = null)), close())}>
            Remove the home
          </button>
        )}
      </form>
    </Dialog>
  );
}

// ---------------------------------------------------------------- statements

const SAMPLE_CSV = `Date,Description,Amount,Balance
02/01/2027,SALARY,2650.00,3120.00
05/01/2027,RENT,-1150.00,1970.00
12/01/2027,CASH WITHDRAWAL,-600.00,1370.00
22/01/2027,TRANSFER SAVER 4471,-500.00,870.00
02/03/2027,SALARY,2650.00,3410.00
06/03/2027,RENT,-1150.00,2260.00
`;

function Statements({ c, change }: Part) {
  const f = findings(c);
  const q = questionnaire(c);
  const [adding, setAdding] = useState(false);
  const [error, setError] = useState("");
  const acc = c.account;
  return (
    <>
      <Card
        title="Points to ask about"
        note={acc ? `Checks on ${nameOf(c, acc.holder)}'s account ending ${acc.last4}. A gap is a reason to ask a question. It does not show that anyone did anything wrong.` : undefined}
        action={<button onClick={() => (setError(""), setAdding(true))}>{acc ? "Replace statements" : "Add statements"}</button>}
      >
        {!acc && <p className="muted">No statements yet. Download a CSV file from the bank, then add it here. The checks look for missing months, sums that don&apos;t add up, large cash withdrawals and accounts nobody listed.</p>}
        {acc && !f.length && <p>Nothing stood out in these statements.</p>}
        <ul className="points">
          {f.map((x) => (
            <li key={x.id}>
              <b>{x.text}</b>
              <p>Ask: {x.question}</p>
            </li>
          ))}
        </ul>
        {q.length > 0 && (
          <>
            <button className="ghost" onClick={() => save("questionnaire-draft.txt", q.map((t, i) => `${i + 1}. ${t}`).join("\r\n\r\n"), "text/plain")}>
              Download draft questionnaire
            </button>
            <p className="muted small">Read each question and change anything you disagree with. The limit is 4 pages.</p>
          </>
        )}
      </Card>
      {acc && (
        <Card title="What was checked">
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>Month</th>
                  <th className="num">Opening</th>
                  <th className="num">In</th>
                  <th className="num">Out</th>
                  <th className="num">Closing</th>
                  <th>Adds up</th>
                </tr>
              </thead>
              <tbody>
                {acc.months.map((m) => {
                  const sum = (sign: 1 | -1) => m.txns.filter((t) => t.pence * sign > 0).reduce((n, t) => n + t.pence * sign, 0);
                  const ok = m.opening + sum(1) - sum(-1) === m.closing;
                  return (
                    <tr key={m.month}>
                      <td>{monthName(m.month)}</td>
                      {[m.opening, sum(1), sum(-1), m.closing].map((n, i) => (
                        <td key={i} className="num">
                          {pounds(n / 100)}
                        </td>
                      ))}
                      <td className={ok ? "good" : "warn"}>{ok ? "Yes" : "No"}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </Card>
      )}
      {adding && (
        <Dialog title="Add bank statements" onClose={() => setAdding(false)}>
          <form
            className="grid"
            onSubmit={async (e) => {
              const v = form(e);
              const file = (e.currentTarget.elements.namedItem("file") as HTMLInputElement).files?.[0];
              setError("");
              try {
                if (!file) return;
                if (file.size > 400_000) throw new Error("This demo takes files up to 400 KB.");
                const { months, rows } = parseBankCsv(await file.text());
                if (rows > 1500) throw new Error("This demo takes up to 1,500 transactions. Use a shorter period.");
                if (months.length > 36) throw new Error("This demo takes up to 36 months.");
                const account = { holder: v("holder") as "client" | "other", last4: v("last4"), listed: [...new Set([v("last4"), ...(v("listed").match(/\d{4}/g) ?? [])])].slice(0, 20), months };
                checkAccount(account, "");
                change((n) => void (n.account = account));
                setAdding(false);
              } catch (x) {
                setError((x as Error).message);
              }
            }}
          >
            <Field label="CSV file" hint="Needs Date, Description, Amount and Balance columns. Please use invented data." wide>
              <input name="file" type="file" accept=".csv,text/csv" required />
            </Field>
            <p className="wide">
              <button type="button" className="link" onClick={() => save("sample-statements.csv", SAMPLE_CSV, "text/csv")}>
                Download a sample file to try
              </button>
            </p>
            <Field label="Whose account">
              <select name="holder" defaultValue="other">
                <option value="other">{c.other}</option>
                <option value="client">{c.client}</option>
              </select>
            </Field>
            <Field label="Last four digits">
              <input name="last4" required inputMode="numeric" pattern="\d{4}" maxLength={4} placeholder="1234" />
            </Field>
            <Field label="Other accounts they have declared" hint="Last four digits, with commas between." wide>
              <input name="listed" placeholder="5530, 0932" />
            </Field>
            <p className="bad wide" role="alert">
              {error}
            </p>
            <button>Check these statements</button>
          </form>
        </Dialog>
      )}
    </>
  );
}

// ---------------------------------------------------------------- documents

function Documents({ c, today, change, flush }: Part & { flush: () => Promise<void> }) {
  const [open, setOpen] = useState<CaseDoc | "new" | null>(null);
  const [q, setQ] = useState("");
  const [ids, setIds] = useState<string[] | null>(null);
  const [error, setError] = useState("");
  const [text, setText] = useState("");
  const list = ids ? ids.flatMap((id) => c.docs.find((d) => d.id === id) ?? []) : [...c.docs].sort((a, b) => b.date.localeCompare(a.date));
  const d = open && open !== "new" ? open : null;
  const kinds = Object.keys(DOC_KINDS) as CaseDoc["kind"][];
  const label = (k: string) => k[0].toUpperCase() + k.slice(1);
  return (
    <>
      <Card title={`${c.docs.length} documents`} action={<button onClick={() => (setText(""), setOpen("new"))}>Add a document</button>}>
        <form
          className="search"
          onSubmit={async (e) => {
            e.preventDefault();
            if (!q.trim()) return setIds(null);
            setError("");
            try {
              await flush();
              setIds(await api.search(c.id, q.trim()));
            } catch (x) {
              setError((x as Error).message);
            }
          }}
        >
          <input value={q} maxLength={200} onChange={(e) => setQ(e.target.value)} placeholder="Search by meaning: what did they say about savings?" aria-label="Search this case's documents" />
          <button>Search</button>
          {ids && (
            <button type="button" className="ghost" onClick={() => (setIds(null), setQ(""))}>
              Show all
            </button>
          )}
        </form>
        {error && <p className="bad">{error}</p>}
        {!list.length && <p className="muted">{ids ? "Nothing matched." : "No documents yet. Add the first one."}</p>}
        <ul className="rows">
          {list.map((x) => (
            <li key={x.id}>
              <button className="row" onClick={() => (setText(x.text), setOpen(x))}>
                <b>{x.title}</b>
                <span>
                  {label(x.kind)}, {nameOf(c, x.from)}
                </span>
                <span>{longDate(x.date)}</span>
                <span>
                  {x.pages} {x.pages === 1 ? "page" : "pages"}
                </span>
              </button>
            </li>
          ))}
        </ul>
      </Card>
      {d && !d.own && (
        <Dialog title={d.title} onClose={() => setOpen(null)}>
          <p className="muted">
            {label(d.kind)} from {nameOf(c, d.from)}, {longDate(d.date)}, {d.pages} pages. {d.include ? "In the bundle." : "Not in the bundle."}
          </p>
          <p>{d.text}</p>
          <p className="muted small">A sample document, shown as a short summary.</p>
        </Dialog>
      )}
      {(open === "new" || d?.own) && (
        <Dialog title={d ? "Edit document" : "Add a document"} onClose={() => setOpen(null)}>
          <form
            className="grid"
            onSubmit={(e) => {
              const v = form(e);
              const kind = v("kind") as CaseDoc["kind"];
              const next: CaseDoc = { id: d?.id ?? newId(), title: v("title"), kind, section: DOC_KINDS[kind], date: v("date"), pages: Number(v("pages")) || 1, from: v("from") as CaseDoc["from"], include: d?.include ?? false, text, own: true };
              change((n) => void (n.docs = d ? n.docs.map((x) => (x.id === d.id ? next : x)) : [...n.docs, next]));
              setOpen(null);
            }}
          >
            <Field label="Title" wide>
              <input name="title" required maxLength={120} defaultValue={d?.title} placeholder="Letter from the building society" />
            </Field>
            <Field label="Type">
              <select name="kind" defaultValue={d?.kind ?? "letter"}>
                {kinds.map((k) => (
                  <option key={k} value={k}>
                    {label(k)}
                  </option>
                ))}
              </select>
            </Field>
            <Field label="From">
              <select name="from" defaultValue={d?.from ?? "client"}>
                {(["client", "other", "joint", "court"] as const).map((o) => (
                  <option key={o} value={o}>
                    {nameOf(c, o)}
                  </option>
                ))}
              </select>
            </Field>
            <Field label="Date">
              <input name="date" type="date" required defaultValue={d?.date ?? today} />
            </Field>
            <Field label="Pages">
              <input name="pages" type="number" required min={1} max={2000} defaultValue={d?.pages ?? 1} />
            </Field>
            <Field label="What it says" hint={`Paste the text or a short summary. ${text.length.toLocaleString("en-GB")} of 6,000 characters. The assistant reads this.`} wide>
              <textarea rows={7} maxLength={6000} value={text} onChange={(e) => setText(e.target.value)} />
            </Field>
            <button>{d ? "Save" : "Add document"}</button>
            {d && (
              <button type="button" className="ghost danger" onClick={() => (change((n) => void (n.docs = n.docs.filter((x) => x.id !== d.id))), setOpen(null))}>
                Delete document
              </button>
            )}
          </form>
        </Dialog>
      )}
    </>
  );
}

// ---------------------------------------------------------------- bundle

function Bundle({ c, change }: Part) {
  const b = caseBundle(c);
  const at = new Map([...b.preliminary, ...b.index].map((e) => [e.doc.id, e]));
  const mark = { pass: ["OK", "good"], warn: ["Check", "warn"], fail: ["Fix", "bad"] } as const;
  const set = (ids: string[], on: boolean) => change((n) => n.docs.forEach((d) => ids.includes(d.id) && (d.include = on)));
  return (
    <div className="split even">
      <Card title="Checks">
        <ul className="checks">
          {b.checks.map((k) => (
            <li key={k.id}>
              <b className={mark[k.level][1]}>{mark[k.level][0]}</b>
              <span>
                {k.text}{" "}
                {(k.id === "wp" || k.id === "left-out") && k.docs.length > 0 && (
                  <button className="link" onClick={() => set(k.docs, false)}>
                    Take out
                  </button>
                )}
              </span>
            </li>
          ))}
        </ul>
        <p className="muted small">
          Source:{" "}
          <a href={LAW.find((l) => l.id === "l10")!.url} target="_blank" rel="noreferrer">
            PD27A
          </a>
          . If your client has no lawyer and the other side does, their lawyer normally prepares the bundle.
        </p>
      </Card>
      <Card
        title="Contents and page numbers"
        action={
          <button className="ghost" onClick={() => save("bundle-index.csv", bundleCsv(b), "text/csv")}>
            Download index
          </button>
        }
      >
        {!c.docs.length && <p className="muted">Add documents first, then choose which go in the bundle.</p>}
        {BUNDLE_SECTIONS.map((s) => {
          const docs = inBundleOrder(c.docs).filter((d) => d.section === s);
          return (
            docs.length > 0 && (
              <fieldset key={s}>
                <legend>{s}</legend>
                {docs.map((d) => {
                  const e = at.get(d.id);
                  return (
                    <label key={d.id} className={e ? "" : "out"}>
                      <input type="checkbox" checked={d.include} onChange={() => set([d.id], !d.include)} />
                      <span>{d.title}</span>
                      <span className="num">{e ? `${s === "Preliminary" ? "P" : ""}${e.from}–${e.to}` : `${d.pages} ${d.pages === 1 ? "page" : "pages"}, out`}</span>
                    </label>
                  );
                })}
              </fieldset>
            )
          );
        })}
      </Card>
    </div>
  );
}

// ---------------------------------------------------------------- review

function Review({ c, today }: Part) {
  return (
    <div className="split even">
      <Card title="Get the case checked" note="Optional, at any stage. It is most worth doing before signing a consent order, accepting a clean break, sharing a pension or transferring a home.">
        <button onClick={() => save("review-pack.html", reviewPack(c, today), "text/html")}>Download review pack</button>
        <p>One file with the assets, evidence, dates, open points, bundle checks and the record of AI use. You send it yourself. This app does not send it to anyone.</p>
        <h3>Questions to ask them</h3>
        <ul className="bullets">
          {lawyerQuestions(c).map((q) => (
            <li key={q}>{q}</li>
          ))}
        </ul>
      </Card>
      <Card title="Where to find someone" note="Ask for a fixed price in writing before you start.">
        <ul className="rows">
          {REVIEW_LINKS.map((l) => (
            <li key={l.url}>
              <a href={l.url} target="_blank" rel="noreferrer">
                {l.label}
              </a>
              <span className="muted">, {l.by}</span>
              <p>{l.note}</p>
            </li>
          ))}
        </ul>
      </Card>
    </div>
  );
}
