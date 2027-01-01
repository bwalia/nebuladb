import type { HearingType } from "./rules.ts";

/** Roles, not names: every case has its own people. */
export type Party = "client" | "other" | "joint";

/** A: valued by an agreed expert. B: independent document. C: price guide. D: indirect. E: no value evidence. */
export type Grade = "A" | "B" | "C" | "D" | "E";

export const ASSET_KINDS = ["property", "cash", "business", "item", "debt", "pension"] as const;

export interface Asset {
  id: string;
  label: string;
  owner: Party;
  kind: (typeof ASSET_KINDS)[number];
  /** Pounds; negative for a debt; null when nothing supports a figure. */
  value: number | null;
  grade: Grade;
  evidence: string;
  note?: string;
}

export interface Home {
  appraisals: number[];
  mortgage: number;
  saleCostPct: number;
}

/** Whole pence. */
export interface Txn {
  date: string;
  text: string;
  pence: number;
}

export interface Statement {
  /** YYYY-MM */
  month: string;
  opening: number;
  closing: number;
  txns: Txn[];
}

export interface Account {
  holder: "client" | "other";
  last4: string;
  /** Last four digits of accounts the holder has declared. */
  listed: string[];
  months: Statement[];
}

export type Section = "Preliminary" | "Applications and orders" | "Statements" | "Expert reports" | "Other";

/** Each kind of document, and the bundle section it belongs in. */
export const DOC_KINDS = {
  "case summary": "Preliminary", issues: "Preliminary", chronology: "Preliminary", "position statement": "Preliminary", "asset schedule": "Preliminary",
  application: "Applications and orders", order: "Applications and orders",
  "form e": "Statements", statement: "Statements", questionnaire: "Statements",
  valuation: "Expert reports",
  "bank statements": "Other", messages: "Other", "settlement letter": "Other", photographs: "Other", "pension letter": "Other", letter: "Other",
} as const satisfies Record<string, Section>;
export type DocKind = keyof typeof DOC_KINDS;

export interface CaseDoc {
  id: string;
  title: string;
  kind: DocKind;
  section: Section;
  date: string;
  pages: number;
  from: Party | "court";
  /** In the draft bundle. */
  include: boolean;
  text: string;
  /** Added by the visitor; stored in their own NebulaDB bucket. */
  own?: boolean;
}

export interface Task {
  id: string;
  text: string;
  due: string;
  done: boolean;
}

export interface LogEntry {
  at: string;
  question: string;
  model: string;
  result: string;
}

export interface Case {
  id: string;
  /** One of the built-in invented cases. */
  sample: boolean;
  client: string;
  other: string;
  /** What the client asked the court for, and the family's position, in a sentence or two. */
  summary: string;
  stage: HearingType;
  hearing: string;
  home: Home | null;
  assets: Asset[];
  account: Account | null;
  docs: CaseDoc[];
  /** Ids of court deadlines already met. */
  done: string[];
  tasks: Task[];
  log: LogEntry[];
}

export interface Workspace {
  /** The date the app treats as today, so the sample cases stay mid-flow. */
  today: string;
  cases: Case[];
}
