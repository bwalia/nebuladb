import { useState } from "react";
import { LAW, LAW_CHECKED } from "../../core/law.ts";
import { api } from "./api.ts";
import { Card } from "./ui.tsx";

export function LawLibrary() {
  const [q, setQ] = useState("");
  const [ids, setIds] = useState<string[] | null>(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const shown = ids ? ids.flatMap((id) => LAW.find((l) => l.id === id) ?? []) : LAW;
  return (
    <>
      <h1>Law library</h1>
      <Card>
        <p className="muted">Short summaries written for this demo and checked against the linked pages on {LAW_CHECKED}. Read the original before you rely on it.</p>
        <form
          className="search"
          onSubmit={async (e) => {
            e.preventDefault();
            if (!q.trim()) return setIds(null);
            setBusy(true);
            setError("");
            try {
              setIds(await api.law(q.trim()));
            } catch (x) {
              setError((x as Error).message);
            }
            setBusy(false);
          }}
        >
          <input value={q} maxLength={200} onChange={(e) => setQ(e.target.value)} placeholder="Ask in everyday words: who pays the lawyers?" aria-label="Search the law library" />
          <button disabled={busy}>{busy ? "Searching" : "Search"}</button>
          {ids && (
            <button type="button" className="ghost" onClick={() => (setIds(null), setQ(""))}>
              Show all
            </button>
          )}
        </form>
        {error && <p className="bad">{error}</p>}
        <ul className="rows">
          {shown.map((l) => (
            <li key={l.id}>
              <h3>{l.title}</h3>
              <p>{l.text}</p>
              <a href={l.url} target="_blank" rel="noreferrer">
                {l.ref}
              </a>
              {!l.checked && <span className="warn small"> Not checked: the official page was unavailable</span>}
            </li>
          ))}
        </ul>
      </Card>
    </>
  );
}
