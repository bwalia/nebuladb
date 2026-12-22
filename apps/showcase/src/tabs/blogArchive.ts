/**
 * Pure helpers for the showcase blog sidebar and archive (Blog Sidebar
 * Standard v1). No DOM, no React: unit-tested by blogArchive.test.ts.
 *
 * All date maths is UTC; weeks start on MONDAY. Labels are pinned to
 * day-month-year ("Week of 14 Dec 2026", "December 2026").
 *
 * Routes (hash router, like the rest of the showcase):
 *   #/blog/<slug>[#<heading-id>]       a post, optionally scrolled to a section
 *   #/blog/archive[/page/<n>]          every post
 *   #/blog/archive/<yyyy>              a year
 *   #/blog/archive/<yyyy>/<mm>         a month (mm zero-padded)
 *   #/blog/archive/week/<yyyy-mm-dd>   the Monday-start week
 */

export interface ArchivePost {
  slug: string;
  title: string;
  date: string; // YYYY-MM-DD
  summary?: string;
  tags?: string[];
  categories?: string[];
}

const MONTHS = [
  "January", "February", "March", "April", "May", "June",
  "July", "August", "September", "October", "November", "December",
];
const MONTHS_SHORT = MONTHS.map((m) => m.slice(0, 3));

export const pad2 = (n: number) => String(n).padStart(2, "0");

export function parseDate(value: string | Date | null | undefined): Date | null {
  if (!value) return null;
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : value;
  const d = new Date(/^\d{4}-\d{2}-\d{2}$/.test(value) ? `${value}T00:00:00Z` : value);
  return Number.isNaN(d.getTime()) ? null : d;
}

export function isoDay(d: Date): string {
  return `${d.getUTCFullYear()}-${pad2(d.getUTCMonth() + 1)}-${pad2(d.getUTCDate())}`;
}

/** Monday 00:00 UTC of the week containing `date`. */
export function weekStart(date: string | Date): Date | null {
  const d = parseDate(date);
  if (!d) return null;
  const day = (d.getUTCDay() + 6) % 7; // Mon=0 … Sun=6
  return new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() - day));
}

/** "14 Dec 2026" */
export function formatDayShort(date: string | Date): string {
  const d = parseDate(date);
  if (!d) return "";
  return `${d.getUTCDate()} ${MONTHS_SHORT[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
}

/** "14 December 2026" */
export function formatDayLong(date: string | Date): string {
  const d = parseDate(date);
  if (!d) return "";
  return `${d.getUTCDate()} ${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
}

export function monthName(month: number /* 1-12 */): string {
  return MONTHS[month - 1];
}

export const weekLabel = (start: string) => `Week of ${formatDayShort(start)}`;

function dated<P extends ArchivePost>(posts: P[]) {
  return posts
    .map((post) => ({ post, date: parseDate(post.date) }))
    .filter((x): x is { post: P; date: Date } => x.date !== null)
    .sort((a, b) => b.date.getTime() - a.date.getTime() || a.post.slug.localeCompare(b.post.slug));
}

/** Posts newest first (stable on slug for equal dates). */
export function sortNewest<P extends ArchivePost>(posts: P[]): P[] {
  return dated(posts).map((x) => x.post);
}

export interface MonthNode<P> { year: number; month: number; mm: string; count: number; posts: P[] }
export interface YearNode<P> { year: number; count: number; posts: P[]; months: MonthNode<P>[] }

/** Years desc, each with months desc, counts and posts (newest first). */
export function buildArchiveTree<P extends ArchivePost>(posts: P[]): YearNode<P>[] {
  const years = new Map<number, { year: number; count: number; posts: P[]; months: Map<number, MonthNode<P>> }>();
  for (const { post, date } of dated(posts)) {
    const y = date.getUTCFullYear();
    const m = date.getUTCMonth() + 1;
    let yr = years.get(y);
    if (!yr) years.set(y, (yr = { year: y, count: 0, posts: [], months: new Map() }));
    yr.count++;
    yr.posts.push(post);
    let mo = yr.months.get(m);
    if (!mo) yr.months.set(m, (mo = { year: y, month: m, mm: pad2(m), count: 0, posts: [] }));
    mo.count++;
    mo.posts.push(post);
  }
  return [...years.values()]
    .sort((a, b) => b.year - a.year)
    .map((yr) => ({ ...yr, months: [...yr.months.values()].sort((a, b) => b.month - a.month) }));
}

export interface WeekNode<P> { start: string; label: string; count: number; posts: P[] }

/** Every Monday-start week that has posts, newest first. */
export function weeksWithPosts<P extends ArchivePost>(posts: P[]): WeekNode<P>[] {
  const weeks = new Map<string, WeekNode<P>>();
  for (const { post, date } of dated(posts)) {
    const key = isoDay(weekStart(date)!);
    let w = weeks.get(key);
    if (!w) weeks.set(key, (w = { start: key, label: weekLabel(key), count: 0, posts: [] }));
    w.count++;
    w.posts.push(post);
  }
  return [...weeks.values()].sort((a, b) => b.start.localeCompare(a.start));
}

/** The last `n` weeks that actually contain posts. */
export function recentWeeks<P extends ArchivePost>(posts: P[], n = 4): WeekNode<P>[] {
  return weeksWithPosts(posts).slice(0, n);
}

/** "This week" / "This month" relative to `now`. */
export function currentPeriods(posts: ArchivePost[], now: Date = new Date()) {
  const ws = isoDay(weekStart(now)!);
  const y = now.getUTCFullYear();
  const m = now.getUTCMonth() + 1;
  let week = 0;
  let month = 0;
  for (const { date } of dated(posts)) {
    if (isoDay(weekStart(date)!) === ws) week++;
    if (date.getUTCFullYear() === y && date.getUTCMonth() + 1 === m) month++;
  }
  return {
    week: { start: ws, label: weekLabel(ws), count: week },
    month: { year: y, month: m, mm: pad2(m), label: `${monthName(m)} ${y}`, count: month },
  };
}

const STOPWORDS = new Set(
  ("a an and are as at be by for from how in into is it its of on or our the this to with your you " +
    "what why when who will can now new more than that just make making like work works using use " +
    "we was were has have had not but all one two out off most every each without within about after before over under also")
    .split(" "),
);

const norm = (s: string) =>
  s.toLowerCase().replace(/[^\p{L}\p{N}]+/gu, "-").replace(/^-|-$/g, "");

function tagKeys(p: ArchivePost): Set<string> {
  return new Set([...(p.tags ?? []), ...(p.categories ?? [])].map(norm).filter(Boolean));
}

/** Words of >= 3 chars, minus stopwords and `ignore` (e.g. the brand every post shares). */
export function tokens(text: string | undefined, ignore: string[] = []): Set<string> {
  const skip = new Set(ignore.map((w) => w.toLowerCase()));
  return new Set(
    String(text ?? "")
      .toLowerCase()
      .split(/[^\p{L}\p{N}]+/u)
      .filter((w) => w.length >= 3 && !STOPWORDS.has(w) && !skip.has(w)),
  );
}

/**
 * Score other posts against `current`: shared tag/category = 3, shared
 * title/keyword token = 1 (a token counts when it is in one post's title and
 * the other's title or summary). Recency breaks ties. Score 0 is dropped:
 * never pad with unrelated posts. The current post is excluded.
 */
export function relatedPosts<P extends ArchivePost>(
  current: ArchivePost,
  posts: P[],
  n = 5,
  { ignoreWords = [] as string[] } = {},
): P[] {
  const cTags = tagKeys(current);
  const cTitle = tokens(current.title, ignoreWords);
  const cAll = new Set([...cTitle, ...tokens(current.summary, ignoreWords)]);
  return posts
    .filter((p) => p.slug !== current.slug)
    .map((p) => {
      let score = 0;
      for (const t of tagKeys(p)) if (cTags.has(t)) score += 3;
      const pTitle = tokens(p.title, ignoreWords);
      const pAll = new Set([...pTitle, ...tokens(p.summary, ignoreWords)]);
      const shared = new Set<string>();
      for (const w of pTitle) if (cAll.has(w)) shared.add(w);
      for (const w of cTitle) if (pAll.has(w)) shared.add(w);
      score += shared.size;
      return { post: p, score, t: parseDate(p.date)?.getTime() ?? 0 };
    })
    .filter((x) => x.score > 0)
    .sort((a, b) => b.score - a.score || b.t - a.t)
    .slice(0, n)
    .map((x) => x.post);
}

export function slugifyHeading(text: string): string {
  return (
    text
      .toLowerCase()
      .replace(/['’`]/g, "")
      .replace(/[^\p{L}\p{N}]+/gu, "-")
      .replace(/^-+|-+$/g, "") || "section"
  );
}

export interface TocEntry { level: 2 | 3; id: string; text: string }

/**
 * Stable ids for H2/H3 headings in document order: existing ids are kept,
 * new ones are slugs de-duplicated with -2, -3 … (also against `reserved`).
 */
export function assignHeadingIds(
  headings: { level: number; text: string; id?: string | null }[],
  reserved: Iterable<string> = [],
): TocEntry[] {
  const used = new Set<string>(reserved);
  for (const h of headings) if (h.id) used.add(h.id);
  return headings
    .filter((h) => h.level === 2 || h.level === 3)
    .map((h) => {
      const text = h.text.replace(/\s+/g, " ").trim();
      if (h.id) return { level: h.level as 2 | 3, id: h.id, text };
      const base = slugifyHeading(text);
      let id = base;
      for (let i = 2; used.has(id); i++) id = `${base}-${i}`;
      used.add(id);
      return { level: h.level as 2 | 3, id, text };
    });
}

/* ------------------------------------------------------------------ */
/* Hash routes                                                         */
/* ------------------------------------------------------------------ */

export type BlogRoute =
  | { kind: "list" }
  | { kind: "post"; slug: string; section: string | null }
  | { kind: "archive"; year?: number; month?: number; week?: string; page: number };

export const BLOG_HASH = "#/blog";

export function archiveHref(sel: { year?: number; month?: number; week?: string; page?: number } = {}): string {
  let h = `${BLOG_HASH}/archive`;
  if (sel.week) h += `/week/${sel.week}`;
  else if (sel.year) h += `/${sel.year}${sel.month ? `/${pad2(sel.month)}` : ""}`;
  if (sel.page && sel.page > 1) h += `/page/${sel.page}`;
  return h;
}

export function postHref(slug: string, section?: string): string {
  return `${BLOG_HASH}/${slug}${section ? `#${section}` : ""}`;
}

/** Parse `location.hash`; unknown slugs fall back to the post list. */
export function parseBlogHash(hash: string, knownSlugs: Iterable<string>): BlogRoute {
  if (!hash.startsWith(`${BLOG_HASH}/`)) return { kind: "list" };
  const rest = hash.slice(BLOG_HASH.length + 1);
  const [pathPart, section] = [rest.split("#")[0], rest.split("#")[1] ?? null];
  const parts = pathPart.split("/").filter(Boolean);
  if (parts[0] === "archive") {
    let page = 1;
    const pi = parts.indexOf("page");
    if (pi >= 0) {
      page = Math.max(1, parseInt(parts[pi + 1], 10) || 1);
      parts.splice(pi, 2);
    }
    if (parts[1] === "week" && /^\d{4}-\d{2}-\d{2}$/.test(parts[2] ?? "")) return { kind: "archive", week: parts[2], page };
    const year = /^\d{4}$/.test(parts[1] ?? "") ? Number(parts[1]) : undefined;
    const month = year && /^\d{2}$/.test(parts[2] ?? "") ? Number(parts[2]) : undefined;
    return { kind: "archive", year, month: month && month >= 1 && month <= 12 ? month : undefined, page };
  }
  const slug = parts[0];
  for (const s of knownSlugs) if (s === slug) return { kind: "post", slug, section: section ? decodeURIComponent(section) : null };
  return { kind: "list" };
}

/** Posts for an archive selection (newest first). */
export function filterArchive<P extends ArchivePost>(
  posts: P[],
  sel: { year?: number; month?: number; week?: string },
): P[] {
  return sortNewest(posts).filter((p) => {
    const d = parseDate(p.date)!;
    if (sel.week) return isoDay(weekStart(d)!) === sel.week;
    if (sel.year && d.getUTCFullYear() !== sel.year) return false;
    if (sel.month && d.getUTCMonth() + 1 !== sel.month) return false;
    return true;
  });
}
