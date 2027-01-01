/** Text helpers shared with the NebulaDB showcase labs: reading JSON out of a reply, and checking numbers against sources. */

export function lit(v: string): string {
  return `'${v.replace(/'/g, "''")}'`;
}

export function extractJson(text: string): unknown {
  const fenced = text.match(/```(?:json)?\s*([\s\S]*?)```/);
  const body = fenced ? fenced[1] : text;
  const start = body.indexOf("{");
  if (start < 0) throw new Error("no JSON object in the reply");
  let depth = 0;
  let inStr = false;
  for (let i = start; i < body.length; i++) {
    const c = body[i];
    if (inStr) {
      if (c === "\\") i++;
      else if (c === '"') inStr = false;
    } else if (c === '"') inStr = true;
    else if (c === "{") depth++;
    else if (c === "}" && --depth === 0) return JSON.parse(body.slice(start, i + 1));
  }
  throw new Error("unterminated JSON object in the reply");
}

/** Numbers in a text, normalised (commas, currency, % stripped). Citation markers [n] are excluded. */
export function numbersIn(text: string): string[] {
  const clean = text.replace(/\[\d+(?:\s*,\s*\d+)*\]/g, " ");
  // A leading "-" counts only when it isn't glued to a word (ids like cn-3110-02).
  return (clean.match(/(?:(?<!\w)-)?(?<!\w)\d[\d,]*(?:\.\d+)?/g) ?? []).map((n) => n.replace(/,/g, "")).map((n) => (n.includes(".") ? String(Number(n)) : n));
}

/**
 * Every number in `answer` must appear in the evidence (rows/chunks) or in
 * the question. Returns the numbers that don't — those are unsupported.
 * Single digits 0–9 are ignored (list numbering, "step 2").
 */
export function unsupportedNumbers(answer: string, evidence: string[], question = ""): string[] {
  const have = new Set([...evidence.flatMap(numbersIn), ...numbersIn(question)]);
  // Also accept values rounded to 0, 1 or 2 decimals.
  for (const n of [...have]) {
    const x = Number(n);
    if (Number.isFinite(x)) for (const d of [0, 1, 2]) have.add(String(Number(x.toFixed(d))));
  }
  return [...new Set(numbersIn(answer).filter((n) => !/^-?\d$/.test(n) && !have.has(n) && !have.has(String(Number(n)))))];
}

export interface Claim {
  text: string;
  cites: number[];
}

/** Split an answer into sentences with their [n] citations. */
export function claims(answer: string): Claim[] {
  const parts = answer
    .replace(/\n+/g, " \n ")
    .split(/(?<=[.!?])\s+|\n/)
    .map((s) => s.trim())
    .filter((s) => s.length > 2);
  return parts.map((text) => ({
    text,
    cites: [...text.matchAll(/\[(\d+(?:\s*,\s*\d+)*)\]/g)].flatMap((m) => m[1].split(",").map((x) => Number(x.trim()))),
  }));
}
