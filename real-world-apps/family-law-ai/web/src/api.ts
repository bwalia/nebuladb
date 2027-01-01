import type { Checked, Source } from "../../core/case.ts";
import type { Gate } from "../../core/rules.ts";
import type { Case, LogEntry, Workspace } from "../../core/types.ts";

export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

async function call(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<Response> {
  let r: Response;
  try {
    r = await fetch(`/api/${path}`, { method, signal, headers: body === undefined ? {} : { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
  } catch (e) {
    if (signal?.aborted) throw e;
    throw new ApiError(0, "You seem to be offline. Check your connection and try again.");
  }
  if (!r.ok) throw new ApiError(r.status, (await r.json().catch(() => null))?.error ?? "Something went wrong. Please try again.");
  return r;
}
const get = async <T,>(path: string): Promise<T> => (await call("GET", path)).json();

export interface Ai {
  model: string;
  left: number;
}
export interface Step {
  label: string;
  detail: string;
  ms: number;
}
export interface Reply {
  gate?: Gate;
  answer?: Checked;
  sources?: Pick<Source, "title" | "url" | "doc">[];
  model?: string;
  log?: LogEntry;
}

export const api = {
  login: (password: string) => call("POST", "login", { password }),
  logout: () => call("POST", "logout", {}),
  workspace: () => get<{ workspace: Workspace; ai: Ai }>("workspace"),
  reset: async () => (await call("POST", "reset", {})).json() as Promise<{ workspace: Workspace; ai: Ai }>,
  saveCase: ({ log: _log, ...c }: Case) => call("PUT", "case", c),
  deleteCase: (id: string) => call("DELETE", `case?id=${encodeURIComponent(id)}`),
  setToday: (today: string) => call("PUT", "today", { today }),
  law: async (q: string) => (await get<{ ids: string[] }>(`law?q=${encodeURIComponent(q)}`)).ids,
  search: async (caseId: string, q: string) => (await get<{ ids: string[] }>(`search?case=${caseId}&q=${encodeURIComponent(q)}`)).ids,
  async ask(caseId: string, question: string, safe: boolean, onStep: (s: Step) => void): Promise<Reply> {
    const r = await call("POST", "ask", { caseId, question, safe });
    if (r.headers.get("content-type")?.includes("application/json")) return r.json();
    const reader = r.body!.pipeThrough(new TextDecoderStream()).getReader();
    let text = "";
    for (;;) {
      const { done, value } = await reader.read();
      text += value ?? "";
      const lines = text.split("\n");
      text = lines.pop()!;
      for (const l of lines.filter(Boolean)) {
        const o = JSON.parse(l);
        if (o.step) onStep(o.step);
        else if (o.error) throw new ApiError(502, o.error);
        else if (o.answer) return o;
      }
      if (done) throw new ApiError(0, "The connection closed before the answer arrived. Please try again.");
    }
  },
};
