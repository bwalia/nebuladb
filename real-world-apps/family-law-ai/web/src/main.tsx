import "@fontsource-variable/figtree";
import { useCallback, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import type { Case, Workspace } from "../../core/types.ts";
import { caseName } from "../../core/case.ts";
import { longDate } from "../../core/rules.ts";
import { api, ApiError, type Ai } from "./api.ts";
import { CaseView, SECTIONS, type SectionId } from "./CaseView.tsx";
import { Dashboard, NewCase } from "./Dashboard.tsx";
import { LawLibrary } from "./Law.tsx";
import "./style.css";

export type Edit = (id: string, change: (c: Case) => void) => void;
type Saving = "saved" | "saving" | "error";

const parse = () => {
  const [, a = "", id = "", s = ""] = window.location.hash.split("/");
  return { page: a === "case" ? "case" : a === "law" ? "law" : "home", id, section: (SECTIONS.some((x) => x.id === s) ? s : "overview") as SectionId } as const;
};
export const go = (to: string) => {
  window.location.hash = to;
};

function App() {
  const [w, setW] = useState<Workspace | null>(null);
  const [ai, setAi] = useState<Ai>({ model: "", left: 0 });
  const [signedOut, setSignedOut] = useState(false);
  const [loadError, setLoadError] = useState("");
  const [saving, setSaving] = useState<Saving>("saved");
  const [saveError, setSaveError] = useState("");
  const [route, setRoute] = useState(parse);
  const [adding, setAdding] = useState(false);
  const [menu, setMenu] = useState(false);
  const main = useRef<HTMLElement>(null);
  const latest = useRef<Workspace | null>(null);
  const waiting = useRef(new Set<string>());
  const timer = useRef(0);
  const flight = useRef<Promise<void> | null>(null);
  latest.current = w;

  const load = useCallback(async () => {
    setLoadError("");
    try {
      const r = await api.workspace();
      setW(r.workspace);
      setAi(r.ai);
      setSignedOut(false);
    } catch (e) {
      if ((e as ApiError).status === 401) setSignedOut(true);
      else setLoadError((e as Error).message);
    }
  }, []);
  useEffect(() => void load(), [load]);
  useEffect(() => {
    const on = () => {
      setRoute(parse());
      setMenu(false);
      main.current?.scrollTo(0, 0);
      window.scrollTo(0, 0);
    };
    window.addEventListener("hashchange", on);
    return () => window.removeEventListener("hashchange", on);
  }, []);
  useEffect(() => {
    const warn = (e: BeforeUnloadEvent) => saving !== "saved" && e.preventDefault();
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [saving]);

  /** Send every changed case, one batch at a time. */
  const flush = useCallback(async (): Promise<void> => {
    window.clearTimeout(timer.current);
    if (flight.current) await flight.current;
    const ids = [...waiting.current];
    if (!ids.length) return;
    waiting.current.clear();
    flight.current = (async () => {
      for (const id of ids) {
        const c = latest.current?.cases.find((x) => x.id === id);
        if (!c) continue;
        try {
          await api.saveCase(c);
        } catch (e) {
          waiting.current.add(id);
          if ((e as ApiError).status === 401) setSignedOut(true);
          setSaving("error");
          setSaveError((e as Error).message);
          return;
        }
      }
      if (!waiting.current.size) setSaving("saved");
    })();
    await flight.current;
    flight.current = null;
  }, []);

  const edit: Edit = useCallback(
    (id, change) => {
      setW((old) => old && { ...old, cases: old.cases.map((c) => (c.id === id ? ((n) => (change(n), n))(structuredClone(c)) : c)) });
      waiting.current.add(id);
      setSaving("saving");
      window.clearTimeout(timer.current);
      timer.current = window.setTimeout(() => void flush(), 500);
    },
    [flush]
  );
  const attempt = async (work: () => Promise<unknown>) => {
    setSaving("saving");
    try {
      await work();
      setSaving("saved");
      return true;
    } catch (e) {
      setSaving("error");
      setSaveError((e as Error).message);
      return false;
    }
  };

  if (signedOut) return <Login done={load} />;
  if (!w)
    return (
      <div className="center">
        {loadError ? (
          <div className="card narrow">
            <h1>The cases could not be opened</h1>
            <p>{loadError}</p>
            <button onClick={() => void load()}>Try again</button>
          </div>
        ) : (
          <p className="muted">Opening your cases</p>
        )}
      </div>
    );

  const c = route.page === "case" ? w.cases.find((x) => x.id === route.id) : undefined;
  const item = (to: string, label: string, on: boolean) => (
    <a href={`#${to}`} className={on ? "on" : ""} aria-current={on ? "page" : undefined}>
      {label}
    </a>
  );
  return (
    <div className="shell">
      <aside className={menu ? "open" : ""}>
        <div className="brand">
          <img src="/icon.svg" alt="" />
          <span>Family Law AI</span>
          <button className="menu" aria-expanded={menu} onClick={() => setMenu(!menu)}>
            Menu
          </button>
        </div>
        <nav aria-label="Main">
          {item("/", "Dashboard", route.page === "home")}
          {item("/law", "Law library", route.page === "law")}
          <h2>Cases</h2>
          {w.cases.map((x) => (
            <div key={x.id}>
              {item(`/case/${x.id}/overview`, caseName(x), c?.id === x.id)}
              {c?.id === x.id && (
                <div className="sub">
                  {SECTIONS.map((s) => (
                    <div key={s.id}>{item(`/case/${x.id}/${s.id}`, s.label, route.section === s.id)}</div>
                  ))}
                </div>
              )}
            </div>
          ))}
          <button className="add" onClick={() => setAdding(true)}>
            Add a case
          </button>
        </nav>
        <footer>
          <button
            onClick={() =>
              window.confirm("Put the three sample cases back? Your own changes and cases will be deleted.") &&
              void attempt(async () => {
                const r = await api.reset();
                waiting.current.clear();
                setW(r.workspace);
                go("/");
              })
            }
          >
            Start again
          </button>
          <button
            onClick={() =>
              window.confirm("Sign out? Your changes will be deleted from this demo.") &&
              void attempt(async () => {
                await api.logout();
                waiting.current.clear();
                setW(null);
                setSignedOut(true);
                go("/");
              })
            }
          >
            Sign out
          </button>
        </footer>
      </aside>

      <main ref={main}>
        <div className="top">
          <p>
            <b>Prototype.</b> Invented cases, not legal advice. Please don&apos;t enter real names or details.{" "}
            <button className="link" onClick={() => window.location.replace("https://www.bbc.co.uk/weather")}>
              Leave this site quickly
            </button>
          </p>
          <span className={`saving ${saving}`} role="status">
            {saving === "saved" ? "Saved" : saving === "saving" ? "Saving" : "Not saved"}
          </span>
        </div>
        {saving === "error" && (
          <div className="alert">
            <span>{saveError}</span>
            <button
              onClick={() => {
                setSaving("saving");
                if (waiting.current.size) void flush();
                else setSaving("saved");
              }}
            >
              Try again
            </button>
          </div>
        )}
        {route.page === "law" ? (
          <LawLibrary />
        ) : c ? (
          <CaseView
            key={c.id}
            c={c}
            section={route.section}
            today={w.today}
            edit={edit}
            ai={ai}
            setAi={setAi}
            flush={flush}
            addLog={(l) => setW((old) => old && { ...old, cases: old.cases.map((x) => (x.id === c.id ? { ...x, log: [...x.log, l].slice(-100) } : x)) })}
            remove={() =>
              window.confirm(`Delete ${caseName(c)}? This can't be undone.`) &&
              void attempt(async () => {
                waiting.current.delete(c.id);
                await api.deleteCase(c.id);
                setW((old) => old && { ...old, cases: old.cases.filter((x) => x.id !== c.id) });
                go("/");
              })
            }
          />
        ) : (
          <Dashboard
            w={w}
            edit={edit}
            add={() => setAdding(true)}
            setToday={(today) => void attempt(async () => (await api.setToday(today), setW((old) => old && { ...old, today })))}
          />
        )}
        <p className="foot">Demo date: {longDate(w.today)}. Cases are kept for three days after you last use them, then deleted.</p>
      </main>
      {adding && (
        <NewCase
          today={w.today}
          close={() => setAdding(false)}
          create={async (n) => {
            await api.saveCase(n);
            setW((old) => old && { ...old, cases: [...old.cases, n] });
            setAdding(false);
            go(`/case/${n.id}/overview`);
          }}
        />
      )}
    </div>
  );
}

function Login({ done }: { done: () => Promise<void> }) {
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  return (
    <div className="login">
      <section>
        <img src="/icon.svg" alt="" />
        <h1>Divorce money cases, kept in order</h1>
        <p>Court dates, evidence, bank statements and the bundle in one place, with an assistant that shows its sources. For England and Wales.</p>
      </section>
      <form
        onSubmit={async (e) => {
          e.preventDefault();
          const password = String(new FormData(e.currentTarget).get("password"));
          setBusy(true);
          setError("");
          try {
            await api.login(password);
            await done();
          } catch (x) {
            setError((x as Error).message);
          }
          setBusy(false);
        }}
      >
        <h2>Open the demo</h2>
        <label className="field">
          <span>Demo password</span>
          <input name="password" type="password" required autoFocus autoComplete="current-password" aria-describedby="login-error" />
        </label>
        <p id="login-error" className="bad" role="alert">
          {error}
        </p>
        <button disabled={busy}>{busy ? "Opening" : "Open"}</button>
        <p className="muted small">The cases are invented. This is a prototype and not legal advice. Please don&apos;t enter real people&apos;s details.</p>
      </form>
    </div>
  );
}

createRoot(document.getElementById("root")!).render(<App />);
