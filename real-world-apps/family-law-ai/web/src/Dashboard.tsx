import { useState } from "react";
import { caseBundle, caseload, caseName, dues, findings } from "../../core/case.ts";
import { addDays, daysBetween, FIRST_HEARING, HEARINGS, LAST_HEARING, longDate, type HearingType } from "../../core/rules.ts";
import type { Case, Workspace } from "../../core/types.ts";
import type { Edit } from "./main.tsx";
import { Card, Dialog, Field, form, newId, Pill } from "./ui.tsx";

const inDays = (today: string, d: string) => {
  const n = daysBetween(today, d);
  return n === 0 ? "today" : n === 1 ? "tomorrow" : n === -1 ? "yesterday" : n > 0 ? `in ${n} days` : `${-n} days ago`;
};

export function Dashboard({ w, edit, add, setToday }: { w: Workspace; edit: Edit; add: () => void; setToday: (d: string) => void }) {
  const l = caseload(w);
  const [all, setAll] = useState(false);
  const list = all ? l.open : [...l.overdue, ...l.fortnight];
  const cases = [...w.cases].sort((a, b) => a.hearing.localeCompare(b.hearing));
  const tick = (caseId: string, id: string, own: boolean) =>
    edit(caseId, (c) => {
      if (own) c.tasks.find((t) => t.id === id)!.done = true;
      else c.done.push(id);
    });
  return (
    <>
      <div className="title">
        <h1>Dashboard</h1>
        <label className="inline">
          Demo date
          <input type="date" value={w.today} min="2026-12-01" max={LAST_HEARING} onChange={(e) => e.target.value && setToday(e.target.value)} />
        </label>
      </div>
      <dl className="figures">
        <div className={l.overdue.length ? "alarm" : ""}>
          <dt>Overdue</dt>
          <dd>{l.overdue.length}</dd>
        </div>
        <div>
          <dt>Due in the next 14 days</dt>
          <dd>{l.fortnight.length}</dd>
        </div>
        <div>
          <dt>Questions from bank statements</dt>
          <dd>{l.questions}</dd>
        </div>
        <div>
          <dt>Bundle problems to fix</dt>
          <dd>{l.bundleProblems}</dd>
        </div>
      </dl>
      <div className="split">
        <Card
          title={all ? "Everything still to do" : "Do these first"}
          note={all ? undefined : "Overdue, or due in the next 14 days, across every case."}
          action={
            <button className="ghost" onClick={() => setAll(!all)}>
              {all ? "Show fewer" : `Show all ${l.open.length}`}
            </button>
          }
        >
          {list.length ? (
            <ul className="todo">
              {list.map((d) => {
                const c = w.cases.find((x) => x.id === d.caseId)!;
                return (
                  <li key={d.caseId + d.id}>
                    <input type="checkbox" checked={false} onChange={() => tick(d.caseId, d.id, d.own)} aria-label={`Done: ${d.what}, ${caseName(c)}`} />
                    <div>
                      <b>{d.what}</b>
                      <a href={`#/case/${c.id}/dates`}>{caseName(c)}</a>
                    </div>
                    <div className="when">
                      {longDate(d.due)}
                      <Pill s={d.status} />
                    </div>
                  </li>
                );
              })}
            </ul>
          ) : (
            <p className="muted">Nothing is due in the next 14 days.</p>
          )}
        </Card>
        <Card title="Cases" note="In order of the next hearing." action={<button onClick={add}>Add a case</button>}>
          {!cases.length && <p className="muted">No cases yet. Add one, or use Start again to bring the sample cases back.</p>}
          <ul className="cases">
            {cases.map((c) => {
              const d = dues(c, w.today);
              const done = d.filter((x) => x.status === "done").length;
              const issues = caseBundle(c).checks.filter((k) => k.level !== "pass").length;
              const f = findings(c).length;
              return (
                <li key={c.id}>
                  <a href={`#/case/${c.id}/overview`}>
                    <h3>{caseName(c)}</h3>
                    <p>
                      {HEARINGS.find((h) => h.id === c.stage)!.label}, {longDate(c.hearing)}, {inDays(w.today, c.hearing)}
                    </p>
                    <progress value={done} max={d.length} aria-label={`${done} of ${d.length} tasks done`} />
                    <p className="muted small">
                      {done} of {d.length} done{issues ? `, ${issues} bundle ${issues === 1 ? "problem" : "problems"}` : ""}
                      {f ? `, ${f} ${f === 1 ? "question" : "questions"} to ask` : ""}
                    </p>
                  </a>
                </li>
              );
            })}
          </ul>
        </Card>
      </div>
    </>
  );
}

export function NewCase({ today, close, create }: { today: string; close: () => void; create: (c: Case) => Promise<void> }) {
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const start = [addDays(today, 98), LAST_HEARING].sort()[0];
  return (
    <Dialog title="Add a case" onClose={close}>
      <form
        className="grid"
        onSubmit={async (e) => {
          const v = form(e);
          setBusy(true);
          setError("");
          try {
            await create({ id: newId(), sample: false, client: v("client"), other: v("other"), summary: v("summary"), stage: v("stage") as HearingType, hearing: v("hearing"), home: null, assets: [], account: null, docs: [], done: [], tasks: [], log: [] });
          } catch (x) {
            setError((x as Error).message);
            setBusy(false);
          }
        }}
      >
        <Field label="Your client" hint="The person applying. Use an invented name.">
          <input name="client" required maxLength={60} placeholder="Jo Example" />
        </Field>
        <Field label="The other person">
          <input name="other" required maxLength={60} placeholder="Chris Example" />
        </Field>
        <Field label="Next hearing">
          <select name="stage">
            {HEARINGS.map((h) => (
              <option key={h.id} value={h.id}>
                {h.label}
              </option>
            ))}
          </select>
        </Field>
        <Field label="Hearing date">
          <input name="hearing" type="date" required min={FIRST_HEARING} max={LAST_HEARING} defaultValue={start} />
        </Field>
        <Field label="What is the case about?" wide>
          <textarea name="summary" rows={3} maxLength={600} placeholder="What your client is asking for, and any children" />
        </Field>
        <p className="bad wide" role="alert">
          {error}
        </p>
        <button className="wide" disabled={busy}>
          {busy ? "Adding" : "Add the case"}
        </button>
      </form>
    </Dialog>
  );
}
