import { useEffect, useRef, type ReactNode } from "react";
import type { Status } from "../../core/rules.ts";

export const STATUS: Record<Status, string> = { done: "Done", overdue: "Overdue", soon: "Due soon", later: "Later" };
export const Pill = ({ s }: { s: Status }) => <span className={`pill ${s}`}>{STATUS[s]}</span>;

export function Card({ title, note, action, children, className = "" }: { title?: string; note?: ReactNode; action?: ReactNode; children: ReactNode; className?: string }) {
  return (
    <section className={`card ${className}`}>
      {title && (
        <header className="card-head">
          <div>
            <h2>{title}</h2>
            {note && <p className="muted">{note}</p>}
          </div>
          {action}
        </header>
      )}
      {children}
    </section>
  );
}

export function Dialog({ title, onClose, children }: { title: string; onClose: () => void; children: ReactNode }) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const d = ref.current!;
    d.showModal();
    return () => d.close();
  }, []);
  return (
    <dialog ref={ref} onCancel={(e) => (e.preventDefault(), onClose())} aria-label={title}>
      <header className="card-head">
        <h2>{title}</h2>
        <button type="button" className="ghost" onClick={onClose}>
          Close
        </button>
      </header>
      {children}
    </dialog>
  );
}

export const Field = ({ label, hint, children, wide }: { label: string; hint?: string; children: ReactNode; wide?: boolean }) => (
  <label className={`field ${wide ? "wide" : ""}`}>
    <span>{label}</span>
    {children}
    {hint && <small>{hint}</small>}
  </label>
);

export function save(name: string, text: string, type: string) {
  const url = URL.createObjectURL(new Blob([text], { type }));
  Object.assign(document.createElement("a"), { href: url, download: name }).click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export const newId = () => crypto.randomUUID().slice(0, 13);
export const form = (e: React.FormEvent<HTMLFormElement>) => {
  e.preventDefault();
  const f = new FormData(e.currentTarget);
  return (k: string) => String(f.get(k) ?? "").trim();
};
/** "£1,250.50" to 1250.5; null when empty or not a number. */
export const money = (s: string) => {
  const t = s.replace(/[£,\s]/g, "");
  return t && Number.isFinite(Number(t)) ? Number(t) : null;
};
