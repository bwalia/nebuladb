import { useEffect, useRef, useState } from "react";
import type { Case, LogEntry } from "../../core/types.ts";
import { api, type Ai, type Reply, type Step } from "./api.ts";
import { Card } from "./ui.tsx";

interface Turn extends Reply {
  question: string;
  steps: Step[];
  busy: boolean;
  error?: string;
}

const STARTERS = ["What do I need to do next, and by when?", "What do the bank statements show, and what should I ask?", "What are the weak points in my case?", "Is the bundle ready to file?", "Does the divorce end money claims?", "How much will I get?"];

export function Assistant({ c, ai, setAi, flush, addLog, question, clear }: { c: Case; ai: Ai; setAi: (a: Ai) => void; flush: () => Promise<void>; addLog: (l: LogEntry) => void; question: string; clear: () => void }) {
  const [turns, setTurns] = useState<Turn[]>([]);
  const [q, setQ] = useState("");
  const count = useRef(0);
  const busy = turns.some((t) => t.busy);

  const run = async (text: string, safe = false) => {
    const at = count.current++;
    const turn: Turn = { question: text, steps: [], busy: true };
    const show = () => setTurns((all) => Object.assign([...all], { [at]: { ...turn, steps: [...turn.steps] } }));
    show();
    setQ("");
    try {
      // The assistant reads the saved case, so save first.
      await flush();
      Object.assign(turn, await api.ask(c.id, text, safe, (s) => (turn.steps.push(s), show())));
      if (turn.log) addLog(turn.log);
      if (turn.answer) setAi({ ...ai, left: Math.max(0, ai.left - 1) });
    } catch (e) {
      turn.error = (e as Error).message;
    }
    turn.busy = false;
    show();
  };
  useEffect(() => {
    if (question && !busy) {
      clear();
      void run(question);
    }
  }, [question, busy]);

  return (
    <>
      <Card title="Ask about this case" note="It searches the case file and the law library, runs the app's own checks, then answers with sources. Sentences that don't match a source are removed.">
        <form
          className="search"
          onSubmit={(e) => {
            e.preventDefault();
            if (q.trim() && !busy) void run(q.trim());
          }}
        >
          <input value={q} maxLength={400} onChange={(e) => setQ(e.target.value)} placeholder="Ask a question" aria-label="Your question" />
          <button disabled={busy || !q.trim()}>{busy ? "Working" : "Ask"}</button>
        </form>
        <div className="asks">
          {STARTERS.map((s) => (
            <button key={s} className="ghost" disabled={busy} onClick={() => void run(s)}>
              {s}
            </button>
          ))}
        </div>
        <p className="muted small">
          Answers come from Claude on Amazon Bedrock in London. {ai.left} {ai.left === 1 ? "question" : "questions"} left this hour.
        </p>
      </Card>
      {[...turns].reverse().map((t, i) => (
        <Answer key={turns.length - i} t={t} c={c} busy={busy} carryOn={() => void run(t.question, true)} />
      ))}
      {c.log.length > 0 && (
        <Card title="Record of AI use" note="The judges' guidance says to keep one. It goes in the review pack.">
          <ul className="log">
            {c.log.map((l, i) => (
              <li key={i}>
                <span className="muted">{l.at}</span> {l.question} <span className="muted">{l.result}.</span>
              </li>
            ))}
          </ul>
        </Card>
      )}
    </>
  );
}

function Answer({ t, c, busy, carryOn }: { t: Turn; c: Case; busy: boolean; carryOn: () => void }) {
  const cited = [...new Set(t.answer?.sentences.flatMap((s) => s.cites) ?? [])].sort((a, b) => a - b);
  const review = `#/case/${c.id}/review`;
  return (
    <section className={`card answer ${t.gate && t.gate.kind !== "refuse" ? "urgent" : ""}`} aria-live="polite">
      <h2>{t.question}</h2>
      {t.busy && <p className="working">{t.steps.length ? `Done: ${t.steps[t.steps.length - 1].label.toLowerCase()}. Working on the next step.` : "Choosing what to look at."}</p>}
      {t.error && <p className="bad">{t.error}</p>}
      {t.gate && (
        <>
          <h3>{t.gate.title}</h3>
          <p>{t.gate.text}</p>
          {t.gate.kind === "danger" ? (
            <button className="ghost" disabled={busy} onClick={carryOn}>
              Nobody is in danger, answer my question
            </button>
          ) : (
            <a href={review}>Find a solicitor or barrister</a>
          )}
        </>
      )}
      {t.answer && (
        <>
          <p className="prose">
            {t.answer.sentences.length
              ? t.answer.sentences.map((s, i) => (
                  <span key={i}>
                    {s.text}
                    {s.cites.length > 0 && <sup>[{s.cites.join(", ")}]</sup>}{" "}
                  </span>
                ))
              : "Nothing in the answer matched a source, so it is not shown. Try asking in a different way."}
          </p>
          {cited.length > 0 && (
            <ol className="sources">
              {cited.map((n) => {
                const s = t.sources![n - 1];
                return (
                  <li key={n}>
                    [{n}] {s.url ? <a href={s.url} target="_blank" rel="noreferrer">{s.title}</a> : s.doc ? <a href={`#/case/${c.id}/documents`}>{s.title}</a> : s.title}
                  </li>
                );
              })}
            </ol>
          )}
          {t.answer.removed.length > 0 && (
            <details>
              <summary>
                {t.answer.removed.length} {t.answer.removed.length === 1 ? "sentence was" : "sentences were"} removed by the checks
              </summary>
              <ul className="bullets">
                {t.answer.removed.map((r, i) => (
                  <li key={i}>
                    {r.text} Removed because {r.why}.
                  </li>
                ))}
              </ul>
            </details>
          )}
          <p className="muted small">
            Check it before you use it, or <a href={review}>ask a lawyer to look</a>.
          </p>
        </>
      )}
      {t.steps.length > 0 && (
        <details>
          <summary>How it worked this out</summary>
          <ol className="steps">
            {t.steps.map((s, i) => (
              <li key={i}>
                <b>{s.label}</b> ({(s.ms / 1000).toFixed(1)} s) <span className="muted">{s.detail}</span>
              </li>
            ))}
          </ol>
        </details>
      )}
    </section>
  );
}
