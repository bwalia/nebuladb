/**
 * The video library (#/videos): narrated walkthroughs of every demo.
 *
 * Recorded videos are described by src/videos/generated/<slug>.json, written
 * by tours/record-videos.mjs next to public/videos/<slug>.mp4 (+ poster and
 * WebVTT captions). The Source Supplies tours come from that site's own
 * catalogue. Everything here is derived; edit the tour files, not this list.
 */
import { DEMOS } from "../source/site/catalog";

export interface Chapter {
  /** Seconds from the start. */
  t: number;
  title: string;
}

export interface Video {
  slug: string;
  title: string;
  topic: TopicId;
  tags: string[];
  summary: string;
  /** The demo tab it shows (#/tab/<tab>), if any. */
  tab: string | null;
  hash: string | null;
  duration: number;
  src: string;
  poster: string;
  captions: string | null;
  chapters: Chapter[];
  transcript: string;
  recordedAt: string;
}

export type TopicId =
  | "Overview"
  | "LLM cache"
  | "Vector search"
  | "SQL"
  | "Hybrid search"
  | "RAG & agents"
  | "Business apps"
  | "Industry use cases"
  | "Source Supplies"
  | "Cluster & ops";

export const TOPICS: { id: TopicId; lead: string }[] = [
  { id: "Overview", lead: "What NebulaDB is, in a few minutes." },
  { id: "LLM cache", lead: "Serve paraphrased prompts from a semantic cache instead of calling the model again." },
  { id: "Vector search", lead: "Find things by meaning: nearest neighbours, scores, and similarity-driven decisions." },
  { id: "SQL", lead: "Plain SQL over your buckets, with semantic_match as just another predicate." },
  { id: "Hybrid search", lead: "Keywords, vectors and SQL filters ranked together in one query." },
  { id: "RAG & agents", lead: "Grounded answers with citations, tool-calling agents, MCP and guard rails." },
  { id: "Business apps", lead: "Complete apps built on NebulaDB: support, HR, sales, legal, recruiting and more." },
  { id: "Industry use cases", lead: "Healthcare, finance, insurance, property, engineering and more, each on its own data." },
  { id: "Source Supplies", lead: "A UK B2B supplier's AI apps and agent team, end to end." },
  { id: "Cluster & ops", lead: "Regions, failover, rebalancing and the operations console." },
];

/** "Start here", in order. Missing slugs are skipped. */
const FEATURED = [
  "executive-demo",
  "semantic-llm-cache",
  "semantic-vector-search",
  "sql-workbench",
  "hybrid-sql-vector",
  "rag-chat",
];

const generated = import.meta.glob<Video>("./generated/*.json", { eager: true, import: "default" });

const lengthToSeconds = (l: string) => l.split(":").reduce((n, p) => n * 60 + Number(p), 0);

const sourceSupplies: Video[] = DEMOS.filter((d) => d.video).map((d) => ({
  slug: `source-supplies-${d.video!.src.split("/").pop()!.replace(/\.mp4$/, "")}`,
  title: d.video!.title || d.name,
  topic: "Source Supplies",
  tags: d.keywords
    .split(/[,;]/)
    .map((k) => k.trim().toLowerCase())
    .filter(Boolean)
    .slice(0, 8),
  summary: `${d.problem} ${d.does}`,
  tab: d.id === "labs" ? null : d.id,
  hash: d.id === "labs" ? "#/labs?pack=source" : null,
  duration: lengthToSeconds(d.video!.length),
  src: d.video!.src,
  poster: d.video!.poster,
  captions: null,
  chapters: [],
  transcript: "",
  recordedAt: "2026-11-19",
}));

const topicOrder = (t: TopicId) => TOPICS.findIndex((x) => x.id === t);

export const VIDEOS: Video[] = [...Object.values(generated), ...sourceSupplies].sort(
  (a, b) => topicOrder(a.topic) - topicOrder(b.topic) || a.title.localeCompare(b.title)
);

export const featured: Video[] = FEATURED.map((s) => VIDEOS.find((v) => v.slug === s)).filter(
  (v): v is Video => !!v
);

export const findVideo = (slug: string) => VIDEOS.find((v) => v.slug === slug);

/** The first video showing a demo tab (for the "Watch the video" button). */
export const videoForTab = (tab: string) => VIDEOS.find((v) => v.tab === tab);

export const videoHref = (slug: string, t?: number) => `#/videos/${slug}${t ? `?t=${t}` : ""}`;

export const mmss = (s: number) => `${Math.floor(s / 60)}:${String(Math.round(s) % 60).padStart(2, "0")}`;

/** Every tag with how many videos carry it, most used first. */
export const allTags: { tag: string; count: number }[] = Object.entries(
  VIDEOS.reduce<Record<string, number>>((acc, v) => {
    for (const k of v.tags) acc[k] = (acc[k] ?? 0) + 1;
    return acc;
  }, {})
)
  .map(([tag, count]) => ({ tag, count }))
  .sort((a, b) => b.count - a.count || a.tag.localeCompare(b.tag));

/** Same topic first, then shared tags; never the video itself. */
export function related(v: Video, n = 4): Video[] {
  return VIDEOS.filter((o) => o.slug !== v.slug)
    .map((o) => ({
      o,
      score: (o.topic === v.topic ? 3 : 0) + o.tags.filter((t) => v.tags.includes(t)).length,
    }))
    .filter((x) => x.score > 0)
    .sort((a, b) => b.score - a.score)
    .slice(0, n)
    .map((x) => x.o);
}

/** Next in "Start here", else the next video in the same topic, else the first video. */
export function upNext(v: Video): Video | undefined {
  const i = featured.findIndex((f) => f.slug === v.slug);
  if (i >= 0 && i + 1 < featured.length) return featured[i + 1];
  const same = VIDEOS.filter((o) => o.topic === v.topic);
  const j = same.findIndex((o) => o.slug === v.slug);
  if (j >= 0 && j + 1 < same.length) return same[j + 1];
  return VIDEOS.find((o) => o.topic !== v.topic && topicOrder(o.topic) > topicOrder(v.topic)) ?? VIDEOS[0];
}

/**
 * How well `v` matches a free-text query: 0 when any word is missing,
 * higher for title and tag hits than for the summary or transcript. Words
 * match as word prefixes ("sema" finds semantic).
 */
export function searchScore(v: Video, query: string): number {
  const words = query.toLowerCase().split(/[\s,]+/).filter(Boolean);
  if (!words.length) return 1;
  const fields: [string, number][] = [
    [v.title, 6],
    [v.tags.join(" | "), 5],
    [`${v.topic} ${v.chapters.map((c) => c.title).join(" ")}`, 3],
    [v.summary, 2],
    [v.transcript, 1],
  ];
  let score = 0;
  for (const w of words) {
    const re = new RegExp(`(^|[^a-z0-9])${w.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}`, "i");
    const best = Math.max(0, ...fields.filter(([text]) => re.test(text)).map(([, wgt]) => wgt));
    if (!best) return 0;
    score += best;
  }
  if (v.tags.includes(query.trim().toLowerCase())) score += 10;
  return score;
}
