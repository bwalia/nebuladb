/**
 * Engineering blog — short posts plus long-form tech notes from running
 * NebulaDB in production. Posts are static content; deep links use
 * `#/blog/<slug>` so a post can be shared or opened from the landing page.
 *
 * Every number in these posts comes from the prod run it describes
 * (loader logs, /admin/reliability, kubectl). Nothing is simulated.
 */
import { useEffect, useLayoutEffect, useMemo, useRef, useState, type MouseEvent, type ReactNode } from "react";
import { BlogSidebar, TocList, type SidebarLink } from "../components/BlogSidebar";
import {
  archiveHref,
  assignHeadingIds,
  buildArchiveTree,
  filterArchive,
  formatDayLong,
  formatDayShort,
  monthName,
  parseBlogHash,
  postHref,
  recentWeeks,
  relatedPosts,
  tokens,
  weekLabel,
  type ArchivePost,
  type BlogRoute,
  type TocEntry,
} from "./blogArchive";
import { BLUEPRINTS, GUIDE_BLUEPRINTS, IntentTable, RagArchitectureDiagram } from "../components/RagArchitecture";

export interface PostMeta {
  slug: string;
  kind: "Blog" | "Tech note";
  title: string;
  date: string;
  readMins: number;
  summary: string;
}

export const POSTS: PostMeta[] = [
  {
    slug: "rag-apps-quickly-with-nebula-mcp",
    kind: "Tech note",
    title: "How to set up a NebulaDB RAG application quickly, with NebulaDB MCP",
    date: "2026-10-30",
    readMins: 10,
    summary:
      "One production architecture for shopping, insurance, legal search, estate agents and HMRC Self Assessment: gateway, guardrails, semantic cache, router, RAG, CDC and a human in the loop, and how to stand up the NebulaDB parts from Claude.",
  },
  {
    slug: "leaving-mock-384",
    kind: "Blog",
    title: "Leaving mock-384: real embeddings without tribal wipe lore",
    date: "2026-10-25",
    readMins: 4,
    summary:
      "Prod ran deterministic mock-384 vectors for years because changing dim meant wiping 8M+ docs. We shipped POST /admin/embed/migrate — dump texts, flip to Ollama nomic-embed-text@768, drain with a durable cursor — so the next model change is an API, not a war story.",
  },
  {
    slug: "48gi-without-a-restart",
    kind: "Blog",
    title: "We gave a live NebulaDB leader 16 GB more RAM, without a restart",
    date: "2026-10-13",
    readMins: 3,
    summary:
      "Loading the UK Companies House register pushed our prod leader to 34.1 of 34.4 GB. An in-place pod resize took it to 48Gi with zero restarts, and ingest throughput doubled. Update: two more resizes, to 64Gi and 96Gi, carried it through all 5.17M active companies.",
  },
  {
    slug: "in-place-memory-resize-tech-note",
    kind: "Tech note",
    title: "Tech note: memory, HNSW and an in-place resize on a multi-region NebulaDB cluster",
    date: "2026-10-13",
    readMins: 14,
    summary:
      "The full story: where the memory goes, the memory-aware bulk loader, the near-OOM, why we did not helm upgrade, the exact commands, and what is still open.",
  },
];

const HASH_PREFIX = "#/blog/";

export function blogHref(slug: string) {
  return `${HASH_PREFIX}${slug}`;
}

/** Sidebar/archive view of a post: real fields only, the kind is its category. */
const ARCHIVE_POSTS: (ArchivePost & { meta: PostMeta })[] = POSTS.map((p) => ({
  slug: p.slug,
  title: p.title,
  date: p.date,
  summary: p.summary,
  meta: p,
}));

/** Title words every post shares (the brand): never a reason to relate posts. */
const IGNORE_WORDS = ["nebuladb"];

/**
 * Showcase pages worth linking from a post, picked only when a keyword is in
 * the post's title (configuration, not content).
 */
const RELATED_PAGES: { keywords: string[]; title: string; href: string }[] = [
  { keywords: ["rag"], title: "Try it: RAG chat", href: "#/tab/rag" },
  { keywords: ["mcp"], title: "Try it: MCP server and playground", href: "#/tab/mcp" },
  { keywords: ["embeddings", "embedding", "vectors", "hnsw"], title: "Try it: semantic search", href: "#/tab/search" },
  { keywords: ["cluster", "leader", "region"], title: "Cluster overview", href: "#/tab/overview" },
];

function relatedLinks(post: PostMeta): SidebarLink[] {
  const current = ARCHIVE_POSTS.find((p) => p.slug === post.slug)!;
  const posts = relatedPosts(current, ARCHIVE_POSTS, 5, { ignoreWords: IGNORE_WORDS }).map((p) => ({
    title: p.title,
    href: blogHref(p.slug),
    date: p.date,
  }));
  const words = tokens(post.title, IGNORE_WORDS);
  const pages = RELATED_PAGES.filter((pg) => pg.keywords.some((k) => words.has(k)))
    .slice(0, 3)
    .map(({ title, href }) => ({ title, href }));
  return [...posts, ...pages];
}

function readRoute(): BlogRoute {
  return parseBlogHash(window.location.hash, POSTS.map((p) => p.slug));
}

function scrollMainTop() {
  document.querySelector("main")?.scrollTo({ top: 0 });
}

export function BlogTab() {
  const [route, setRoute] = useState<BlogRoute>(readRoute);

  useEffect(() => {
    const onHash = () => {
      const next = readRoute();
      setRoute((prev) => {
        // A new page (not just a different section of the same post) starts at the top.
        if (!(prev.kind === "post" && next.kind === "post" && prev.slug === next.slug)) scrollMainTop();
        return next;
      });
    };
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  const open = (s: string | null) => {
    window.location.hash = s ? blogHref(s) : "#/blog";
    setRoute(s ? { kind: "post", slug: s, section: null } : { kind: "list" });
    scrollMainTop();
  };

  if (route.kind === "archive") return <ArchiveView route={route} />;
  const post = route.kind === "post" ? POSTS.find((p) => p.slug === route.slug) : undefined;
  if (!post) return <PostList onOpen={open} />;
  return <PostView key={post.slug} post={post} section={route.kind === "post" ? route.section : null} onOpen={open} />;
}

function PostView({ post, section, onOpen }: { post: PostMeta; section: string | null; onOpen: (s: string | null) => void }) {
  const bodyRef = useRef<HTMLDivElement>(null);
  const [toc, setToc] = useState<TocEntry[]>([]);
  const [activeId, setActiveId] = useState<string | null>(null);
  const related = useMemo(() => relatedLinks(post), [post]);
  const year = Number(post.date.slice(0, 4));
  const month = Number(post.date.slice(5, 7));

  // Give every H2/H3 of the rendered post a stable id and build the TOC from them.
  useLayoutEffect(() => {
    const root = bodyRef.current;
    if (!root) return;
    const els = Array.from(root.querySelectorAll<HTMLHeadingElement>("h2, h3"));
    const entries = assignHeadingIds(
      els.map((el) => ({ level: Number(el.tagName[1]), text: el.textContent ?? "", id: el.id || null })),
    );
    els.forEach((el, i) => {
      el.id = entries[i].id;
    });
    setToc(entries);
  }, [post.slug]);

  // Deep link to a section: #/blog/<slug>#<id>
  useEffect(() => {
    if (!section || !toc.length) return;
    const el = document.getElementById(section);
    if (el) {
      el.scrollIntoView({ block: "start" });
      setActiveId(section);
    }
  }, [section, toc]);

  // Active section: the first heading inside the reading band of the scrolling <main>.
  useEffect(() => {
    if (toc.length < 2 || !("IntersectionObserver" in window)) return;
    const els = toc.map((t) => document.getElementById(t.id)).filter((e): e is HTMLElement => !!e);
    const visible = new Map<string, boolean>();
    const io = new IntersectionObserver(
      (entries) => {
        for (const en of entries) visible.set(en.target.id, en.isIntersecting);
        const main = document.querySelector("main");
        // Scrolled to the very end: the last heading on screen is the one being read.
        if (main && main.scrollTop + main.clientHeight >= main.scrollHeight - 2) {
          const bottom = main.getBoundingClientRect().bottom;
          const onScreen = els.filter((el) => el.getBoundingClientRect().top < bottom);
          if (onScreen.length) return setActiveId(onScreen[onScreen.length - 1].id);
        }
        const first = els.find((el) => visible.get(el.id));
        if (first) return setActiveId(first.id);
        const top = (main?.getBoundingClientRect().top ?? 0) + 24;
        let current: string | null = null;
        for (const el of els) if (el.getBoundingClientRect().top < top) current = el.id;
        if (current) setActiveId(current);
      },
      { root: document.querySelector("main"), rootMargin: "0px 0px -65% 0px", threshold: 0 },
    );
    els.forEach((el) => io.observe(el));
    return () => io.disconnect();
  }, [toc]);

  const jump = (id: string, e: MouseEvent<HTMLAnchorElement>) => {
    const el = document.getElementById(id);
    if (!el) return;
    e.preventDefault();
    const reduce = window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
    el.scrollIntoView({ behavior: reduce ? "auto" : "smooth", block: "start" });
    history.replaceState(null, "", window.location.pathname + window.location.search + postHref(post.slug, id));
    setActiveId(id);
  };

  return (
    <div className="lg:grid lg:grid-cols-[minmax(0,1fr)_16rem] lg:gap-8 xl:grid-cols-[minmax(0,1fr)_18rem]">
      <article className="min-w-0 space-y-6">
        <button onClick={() => onOpen(null)} className="btn-secondary !text-xs">
          ← All posts
        </button>
        <PostHeader post={post} />
        {toc.length >= 2 && (
          <details className="card !p-0 lg:hidden">
            <summary className="flex min-h-11 cursor-pointer items-center px-4 text-sm font-semibold text-gray-900 dark:text-ink focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent">
              On this page
            </summary>
            <nav aria-label="On this page" className="px-4 pb-3">
              <TocList toc={toc} activeId={activeId} onJump={jump} slug={post.slug} />
            </nav>
          </details>
        )}
        <div ref={bodyRef} className="space-y-6">
          {post.slug === "rag-apps-quickly-with-nebula-mcp" ? (
            <RagGuidePost />
          ) : post.slug === "leaving-mock-384" ? (
            <LeavingMockPost />
          ) : post.slug === "48gi-without-a-restart" ? (
            <BlogPost onOpen={onOpen} />
          ) : (
            <TechNote />
          )}
        </div>
      </article>
      <BlogSidebar
        posts={ARCHIVE_POSTS}
        toc={toc}
        activeId={activeId}
        onJump={jump}
        slug={post.slug}
        openYear={year}
        selected={{ year, month }}
        related={related}
      />
    </div>
  );
}

const PAGE_SIZE = 20;

function Chip({ href, label, on }: { href: string; label: string; on: boolean }) {
  return (
    <a
      href={href}
      aria-current={on ? "page" : undefined}
      className={`inline-flex min-h-11 items-center rounded-full border px-3 text-xs font-medium transition-colors sm:min-h-8 focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent ${
        on
          ? "border-accent bg-accent/10 text-gray-900 dark:text-accent"
          : "border-gray-200 text-gray-600 hover:border-gray-400 dark:border-edge dark:text-muted dark:hover:border-faint"
      }`}
    >
      {label}
    </a>
  );
}

function ArchiveView({ route }: { route: Extract<BlogRoute, { kind: "archive" }> }) {
  const tree = useMemo(() => buildArchiveTree(ARCHIVE_POSTS), []);
  const weeks = useMemo(() => recentWeeks(ARCHIVE_POSTS, 4), []);
  const { year, month, week, page } = route;
  const list = filterArchive(ARCHIVE_POSTS, { year, month, week });
  const pages = Math.max(1, Math.ceil(list.length / PAGE_SIZE));
  const cur = Math.min(page, pages);
  const shown = list.slice((cur - 1) * PAGE_SIZE, cur * PAGE_SIZE);
  const heading = week
    ? weekLabel(week)
    : year && month
      ? `${monthName(month)} ${year}`
      : year
        ? String(year)
        : "Full archive";
  const yr = year ? tree.find((y) => y.year === year) : undefined;
  const n = list.length;

  return (
    <div className="lg:grid lg:grid-cols-[minmax(0,1fr)_16rem] lg:gap-8 xl:grid-cols-[minmax(0,1fr)_18rem]">
      <section className="min-w-0 space-y-6" aria-labelledby="blog-archive-heading">
        <a href="#/blog" className="btn-secondary !text-xs">← All posts</a>
        <header className="card !p-6">
          <div className="eyebrow">Blog archive</div>
          <h1 id="blog-archive-heading" className="mt-2 text-2xl font-semibold tracking-tight text-gray-900 dark:text-ink">
            {heading}
          </h1>
          <p className="mt-2 text-sm text-gray-600 dark:text-muted">
            {n} post{n === 1 ? "" : "s"}
            {week ? ` published in the week starting Monday ${formatDayShort(week)}` : year ? ` published in ${heading}` : ", newest first"}.
          </p>
        </header>
        <nav aria-label="Filter archive" className="space-y-2">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="eyebrow w-14">Year</span>
            <Chip href={archiveHref()} label="All" on={!year && !week} />
            {tree.map((y) => (
              <Chip key={y.year} href={archiveHref({ year: y.year })} label={`${y.year} (${y.count})`} on={year === y.year && !month} />
            ))}
          </div>
          {yr && (
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="eyebrow w-14">Month</span>
              {yr.months.map((m) => (
                <Chip
                  key={m.month}
                  href={archiveHref({ year: yr.year, month: m.month })}
                  label={`${monthName(m.month)} (${m.count})`}
                  on={month === m.month}
                />
              ))}
            </div>
          )}
          {weeks.length > 0 && (
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="eyebrow w-14">Week</span>
              {weeks.map((w) => (
                <Chip key={w.start} href={archiveHref({ week: w.start })} label={`${w.label} (${w.count})`} on={week === w.start} />
              ))}
            </div>
          )}
        </nav>
        {shown.length ? (
          <ol className="divide-y divide-gray-200 rounded-2xl border border-gray-200 bg-white dark:divide-edge dark:border-edge dark:bg-carbon-900">
            {shown.map((p) => (
              <li key={p.slug} className="px-5 py-4">
                <a
                  href={blogHref(p.slug)}
                  className="text-base font-semibold leading-snug text-gray-900 [overflow-wrap:anywhere] hover:underline dark:text-ink focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent rounded-sm"
                >
                  {p.title}
                </a>
                <div className="mt-1.5 flex flex-wrap items-center gap-2">
                  <time dateTime={p.date} className="font-mono text-xs text-gray-500 dark:text-faint">
                    {formatDayLong(p.date)}
                  </time>
                  <KindBadge kind={p.meta.kind} />
                </div>
              </li>
            ))}
          </ol>
        ) : (
          <p className="card text-sm text-gray-600 dark:text-muted">No posts in this period.</p>
        )}
        {pages > 1 && (
          <nav aria-label="Pagination" className="flex items-center justify-between text-sm">
            {cur > 1 ? <a rel="prev" className="btn-secondary" href={archiveHref({ year, month, week, page: cur - 1 })}>← Newer</a> : <span />}
            <span className="text-gray-500 dark:text-muted">Page {cur} of {pages}</span>
            {cur < pages ? <a rel="next" className="btn-secondary" href={archiveHref({ year, month, week, page: cur + 1 })}>Older →</a> : <span />}
          </nav>
        )}
      </section>
      <BlogSidebar posts={ARCHIVE_POSTS} openYear={year} selected={{ year, month, week }} />
    </div>
  );
}

function PostList({ onOpen }: { onOpen: (slug: string) => void }) {
  return (
    <div className="space-y-4">
      <a href={archiveHref()} className="btn-secondary !text-xs">Browse the full archive →</a>
      <div className="grid gap-4 md:grid-cols-2">
        {POSTS.map((p) => (
          <button
            key={p.slug}
            onClick={() => onOpen(p.slug)}
            className="instrument text-left"
          >
            <div className="flex items-center gap-2">
              <KindBadge kind={p.kind} />
              <span className="eyebrow">{p.date} · {p.readMins} min read</span>
            </div>
            <h3 className="mt-3 text-base font-semibold leading-snug text-gray-900 dark:text-ink">
              {p.title}
            </h3>
            <p className="mt-2 text-sm leading-relaxed text-gray-600 dark:text-muted">{p.summary}</p>
            <span className="mt-3 inline-block text-xs font-medium text-accent">Read →</span>
          </button>
        ))}
      </div>
    </div>
  );
}

function KindBadge({ kind }: { kind: PostMeta["kind"] }) {
  return (
    <span
      className={`rounded-full border px-2 py-0.5 font-mono text-[10px] uppercase tracking-wider ${
        kind === "Blog"
          ? "border-accent/40 bg-accent/10 text-accent"
          : "border-ok/40 bg-ok/10 text-ok"
      }`}
    >
      {kind}
    </span>
  );
}

function PostHeader({ post }: { post: PostMeta }) {
  return (
    <header className="card !p-6 bg-gradient-to-br from-white to-gray-50 dark:from-carbon-900 dark:to-carbon-950">
      <div className="flex items-center gap-2">
        <KindBadge kind={post.kind} />
        <span className="eyebrow">{post.date} · {post.readMins} min read · NebulaDB engineering</span>
      </div>
      <h1 className="mt-3 text-2xl font-semibold tracking-tight text-gray-900 dark:text-ink sm:text-3xl">
        {post.title}
      </h1>
      <p className="mt-3 max-w-3xl text-sm leading-relaxed text-gray-600 dark:text-muted">
        {post.summary}
      </p>
    </header>
  );
}

/* ------------------------------------------------------------------ */
/* Prose primitives                                                    */
/* ------------------------------------------------------------------ */

function Prose({ children }: { children: ReactNode }) {
  return (
    <div className="card !p-6 space-y-4 text-[15px] leading-7 text-gray-700 dark:text-gray-300 max-w-none">
      {children}
    </div>
  );
}

function H2({ id, children }: { id?: string; children: ReactNode }) {
  return (
    <h2 id={id} className="scroll-mt-6 pt-4 text-xl font-semibold tracking-tight text-gray-900 dark:text-ink">
      {children}
    </h2>
  );
}

function H3({ children }: { children: ReactNode }) {
  return <h3 className="scroll-mt-6 pt-2 text-base font-semibold text-gray-900 dark:text-ink">{children}</h3>;
}

function C({ children }: { children: ReactNode }) {
  return (
    <code className="rounded bg-gray-100 px-1 py-0.5 font-mono text-[13px] text-gray-900 dark:bg-carbon-800 dark:text-ink">
      {children}
    </code>
  );
}

function Code({ title, children }: { title?: string; children: string }) {
  return (
    <figure className="overflow-hidden rounded-lg border border-gray-200 dark:border-edge">
      {title && (
        <figcaption className="border-b border-gray-200 bg-gray-50 px-3 py-1.5 font-mono text-[11px] text-gray-500 dark:border-edge dark:bg-carbon-800 dark:text-faint">
          {title}
        </figcaption>
      )}
      <pre className="overflow-x-auto bg-gray-50 p-3 font-mono text-[12.5px] leading-relaxed text-gray-800 dark:bg-carbon-950 dark:text-ink">
        {children}
      </pre>
    </figure>
  );
}

function Callout({ tone = "info", title, children }: { tone?: "info" | "warn" | "ok"; title: string; children: ReactNode }) {
  const cls =
    tone === "warn"
      ? "border-warn/40 bg-warn/5"
      : tone === "ok"
        ? "border-ok/40 bg-ok/5"
        : "border-accent/40 bg-accent/5";
  return (
    <aside className={`rounded-lg border p-4 ${cls}`}>
      <div className="text-sm font-semibold text-gray-900 dark:text-ink">{title}</div>
      <div className="mt-1 text-sm leading-relaxed text-gray-700 dark:text-gray-300">{children}</div>
    </aside>
  );
}

function Figure({ n, caption, children }: { n: number; caption: string; children: ReactNode }) {
  return (
    <figure className="my-2 rounded-lg border border-gray-200 bg-white p-4 dark:border-edge dark:bg-carbon-950">
      {children}
      <figcaption className="mt-3 text-xs leading-relaxed text-gray-500 dark:text-muted">
        <span className="font-semibold text-gray-700 dark:text-ink">Figure {n}.</span> {caption}
      </figcaption>
    </figure>
  );
}

function Table({ head, rows }: { head: string[]; rows: (string | ReactNode)[][] }) {
  return (
    <div className="overflow-x-auto rounded-lg border border-gray-200 dark:border-edge">
      <table className="w-full text-left text-sm">
        <thead className="bg-gray-50 text-xs uppercase tracking-wide text-gray-500 dark:bg-carbon-800 dark:text-faint">
          <tr>{head.map((h) => <th key={h} className="px-3 py-2 font-medium">{h}</th>)}</tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i} className="border-t border-gray-100 dark:border-edge/60">
              {r.map((c, j) => (
                <td key={j} className={`px-3 py-2 ${j === 0 ? "text-gray-600 dark:text-muted" : "font-mono text-gray-900 dark:text-ink"}`}>
                  {c}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Stat({ label, before, after }: { label: string; before: string; after: string }) {
  return (
    <div className="rounded-lg border border-gray-200 p-3 dark:border-edge">
      <div className="eyebrow">{label}</div>
      <div className="mt-1 flex items-baseline gap-2 font-mono">
        <span className="text-sm text-gray-400 line-through dark:text-faint">{before}</span>
        <span className="text-lg font-semibold text-gray-900 dark:text-ink">{after}</span>
      </div>
    </div>
  );
}

/* ------------------------------------------------------------------ */
/* Figures (inline SVG — theme-aware via currentColor + Tailwind)       */
/* ------------------------------------------------------------------ */

/** Figure: prod topology — leader, within-region follower, cross-region peer. */
function TopologyFigure() {
  const box = "fill-white stroke-gray-300 dark:fill-carbon-900 dark:stroke-edge";
  const text = "fill-gray-800 dark:fill-ink";
  const sub = "fill-gray-500 dark:fill-muted";
  return (
    <svg viewBox="0 0 760 330" className="h-auto w-full" role="img" aria-label="NebulaDB prod topology">
      <defs>
        <marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">
          <path d="M0,0 L10,5 L0,10 z" className="fill-gray-400 dark:fill-faint" />
        </marker>
      </defs>
      {/* region frames */}
      <rect x="10" y="10" width="470" height="310" rx="14" className="fill-transparent stroke-gray-300 dark:stroke-edge" strokeDasharray="5 5" />
      <text x="26" y="34" className={`${sub} font-mono`} fontSize="11">REGION us-east-1 · k3s namespace prod</text>
      <rect x="500" y="10" width="250" height="310" rx="14" className="fill-transparent stroke-gray-300 dark:stroke-edge" strokeDasharray="5 5" />
      <text x="516" y="34" className={`${sub} font-mono`} fontSize="11">REGION uk-west-2</text>

      {/* clients */}
      <rect x="30" y="52" width="190" height="52" rx="10" className={box} />
      <text x="125" y="75" textAnchor="middle" className={text} fontSize="13" fontWeight="600">showcase + nginx</text>
      <text x="125" y="93" textAnchor="middle" className={sub} fontSize="11">CH writes pinned to leader</text>

      <rect x="260" y="52" width="200" height="52" rx="10" className={box} />
      <text x="360" y="75" textAnchor="middle" className={text} fontSize="13" fontWeight="600">bulk loader</text>
      <text x="360" y="93" textAnchor="middle" className={sub} fontSize="11">500 docs / POST, memory-aware</text>

      {/* leader */}
      <rect x="110" y="150" width="270" height="78" rx="12" className="fill-accent/10 stroke-accent" strokeWidth="1.5" />
      <text x="245" y="176" textAnchor="middle" className={text} fontSize="14" fontWeight="700">nebuladb (leader)</text>
      <text x="245" y="196" textAnchor="middle" className={sub} fontSize="11">node debworker00 · HNSW dim 384</text>
      <text x="245" y="214" textAnchor="middle" className="fill-accent font-mono" fontSize="11">limit 32Gi → 48Gi (in place)</text>

      {/* follower */}
      <rect x="110" y="258" width="270" height="50" rx="12" className={box} />
      <text x="245" y="280" textAnchor="middle" className={text} fontSize="13" fontWeight="600">nebuladb-follower</text>
      <text x="245" y="297" textAnchor="middle" className={sub} fontSize="11">within-region mirror · debian002 · 32Gi</text>

      {/* region b */}
      <rect x="525" y="150" width="200" height="78" rx="12" className={box} />
      <text x="625" y="176" textAnchor="middle" className={text} fontSize="13" fontWeight="600">nebuladb-region-b</text>
      <text x="625" y="196" textAnchor="middle" className={sub} fontSize="11">peer leader · debian004</text>
      <text x="625" y="214" textAnchor="middle" className={`${sub} font-mono`} fontSize="11">gRPC :50051</text>

      {/* arrows */}
      <path d="M125 104 L200 148" className="stroke-gray-400 dark:stroke-faint" fill="none" markerEnd="url(#arr)" />
      <path d="M360 104 L300 148" className="stroke-gray-400 dark:stroke-faint" fill="none" markerEnd="url(#arr)" />
      <path d="M245 228 L245 256" className="stroke-gray-400 dark:stroke-faint" fill="none" markerEnd="url(#arr)" />
      <text x="252" y="246" className={sub} fontSize="10">WAL tail</text>
      <path d="M380 189 L523 189" className="stroke-gray-400 dark:stroke-faint" fill="none" markerEnd="url(#arr)" />
      <text x="452" y="182" textAnchor="middle" className={sub} fontSize="10">cross-region</text>
    </svg>
  );
}

/**
 * Leader memory while loading, bucketed per 20k docs: trough (min) and
 * peak (max) reading across the batches in that bucket. Source: loader
 * logs (`mem=` is /admin/reliability memory_used_bytes before each batch).
 */
const MEM_SERIES: [number, number, number][] = [
  [0, 15.3, 25.4], [20, 16.0, 24.4], [40, 15.9, 24.5], [60, 15.9, 23.1], [80, 16.6, 23.4],
  [100, 16.3, 24.2], [120, 16.6, 23.7], [140, 16.7, 24.7], [160, 16.7, 24.3], [180, 17.2, 25.0],
  [200, 17.2, 24.0], [220, 17.5, 24.0], [240, 17.4, 24.3], [260, 17.7, 24.9], [280, 16.3, 24.2],
  [300, 17.1, 24.8], [320, 15.5, 24.1], [340, 17.0, 24.4], [360, 16.9, 24.9], [380, 16.0, 24.2],
  [400, 17.3, 23.4], [420, 17.1, 24.5], [440, 17.2, 24.0], [460, 17.1, 23.8], [480, 19.0, 24.1],
  [500, 17.3, 24.4], [520, 19.5, 25.0], [540, 17.7, 25.0], [560, 17.7, 24.6], [580, 18.5, 23.9],
  [600, 18.7, 24.4], [620, 18.0, 24.7], [640, 17.7, 24.8], [660, 18.1, 24.5], [680, 18.8, 24.8],
  [700, 19.2, 26.8], [720, 19.4, 26.9], [740, 20.2, 26.4], [760, 19.8, 26.2], [780, 20.0, 26.7],
  [800, 19.3, 26.7], [820, 21.3, 26.8], [840, 20.6, 26.8], [860, 20.6, 26.3], [880, 21.2, 27.0],
  [900, 20.0, 26.7], [920, 19.5, 26.7], [940, 19.0, 26.0], [960, 18.2, 26.9], [980, 18.4, 26.9],
  [1000, 20.9, 29.5],
];

function MemoryChart() {
  const W = 760, H = 300, L = 48, R = 16, T = 16, B = 40;
  const xMax = 1000, yMin = 10, yMax = 36;
  const x = (k: number) => L + (k / xMax) * (W - L - R);
  const y = (g: number) => T + ((yMax - g) / (yMax - yMin)) * (H - T - B);
  const band =
    MEM_SERIES.map(([k, , hi]) => `${x(k)},${y(hi)}`).join(" ") +
    " " +
    [...MEM_SERIES].reverse().map(([k, lo]) => `${x(k)},${y(lo)}`).join(" ");
  const trough = MEM_SERIES.map(([k, lo]) => `${x(k)},${y(lo)}`).join(" ");
  const grid = "stroke-gray-200 dark:stroke-edge";
  const label = "fill-gray-500 dark:fill-muted";
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="h-auto w-full" role="img" aria-label="Leader memory during bulk load">
      {[10, 15, 20, 25, 30, 35].map((g) => (
        <g key={g}>
          <line x1={L} x2={W - R} y1={y(g)} y2={y(g)} className={grid} />
          <text x={L - 8} y={y(g) + 4} textAnchor="end" fontSize="11" className={label}>{g}</text>
        </g>
      ))}
      {[0, 200, 400, 600, 800, 1000].map((k) => (
        <text key={k} x={x(k)} y={H - B + 18} textAnchor="middle" fontSize="11" className={label}>
          {k === 0 ? "0" : `${k}k`}
        </text>
      ))}
      <text x={(W + L) / 2} y={H - 6} textAnchor="middle" fontSize="11" className={label}>Companies House docs loaded</text>
      <text x={14} y={T + 4} fontSize="11" className={label}>GB</text>

      {/* old hard limit */}
      <line x1={L} x2={W - R} y1={y(34.4)} y2={y(34.4)} className="stroke-bad" strokeDasharray="6 4" />
      <text x={W - R - 4} y={y(34.4) - 6} textAnchor="end" fontSize="11" className="fill-bad">old limit 32Gi = 34.4 GB</text>
      {/* pause thresholds */}
      <line x1={x(0)} x2={x(700)} y1={y(25)} y2={y(25)} className="stroke-warn" strokeDasharray="3 4" />
      <line x1={x(700)} x2={x(1000)} y1={y(27)} y2={y(27)} className="stroke-warn" strokeDasharray="3 4" />
      <text x={x(4)} y={y(25) - 6} fontSize="11" className="fill-warn">loader pauses at 25 GB → 27 GB</text>

      <polygon points={band} className="fill-accent/20" />
      <polyline points={trough} fill="none" className="stroke-accent" strokeWidth="2" />

      {/* idle spike annotation */}
      <circle cx={x(1000)} cy={y(34.1)} r="4" className="fill-bad" />
      <text x={x(1000) - 8} y={y(34.1) + 16} textAnchor="end" fontSize="11" className="fill-bad">34.1 GB idle, no writes</text>
    </svg>
  );
}

/** Figure: decision — helm upgrade (Recreate) vs in-place resize. */
function ResizeFlowFigure() {
  const box = "fill-white stroke-gray-300 dark:fill-carbon-900 dark:stroke-edge";
  const t = "fill-gray-800 dark:fill-ink";
  const s = "fill-gray-500 dark:fill-muted";
  const Step = ({ x0, y0, w, title, sub, cls = box }: { x0: number; y0: number; w: number; title: string; sub: string; cls?: string }) => (
    <g>
      <rect x={x0} y={y0} width={w} height="52" rx="10" className={cls} />
      <text x={x0 + w / 2} y={y0 + 22} textAnchor="middle" className={t} fontSize="12.5" fontWeight="600">{title}</text>
      <text x={x0 + w / 2} y={y0 + 40} textAnchor="middle" className={s} fontSize="11">{sub}</text>
    </g>
  );
  const arrow = "stroke-gray-400 dark:stroke-faint";
  return (
    <svg viewBox="0 0 760 250" className="h-auto w-full" role="img" aria-label="helm upgrade versus in-place resize">
      <defs>
        <marker id="arr2" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">
          <path d="M0,0 L10,5 L0,10 z" className="fill-gray-400 dark:fill-faint" />
        </marker>
      </defs>
      <text x="10" y="22" className="fill-bad font-mono" fontSize="11">A · helm upgrade (strategy: Recreate, RWO local-path PVC)</text>
      <Step x0={10} y0={34} w={160} title="new pod template" sub="limits.memory 48Gi" />
      <Step x0={200} y0={34} w={160} title="old pod killed" sub="index dropped from RAM" cls="fill-bad/10 stroke-bad" />
      <Step x0={390} y0={34} w={170} title="cold recovery" sub="snapshot replay ≈ 45 min" cls="fill-bad/10 stroke-bad" />
      <Step x0={590} y0={34} w={160} title="serving again" sub="504s meanwhile" />
      {[170, 360, 560].map((x0) => <path key={x0} d={`M${x0} 60 L${x0 + 28} 60`} className={arrow} markerEnd="url(#arr2)" />)}

      <text x="10" y="142" className="fill-ok font-mono" fontSize="11">B · kubectl patch pod --subresource resize (K8s 1.36, in-place)</text>
      <Step x0={10} y0={154} w={160} title="patch resize" sub="limits.memory 48Gi" />
      <Step x0={200} y0={154} w={160} title="kubelet → cgroup" sub="memory.max raised" cls="fill-ok/10 stroke-ok" />
      <Step x0={390} y0={154} w={170} title="same process" sub="restartCount 0" cls="fill-ok/10 stroke-ok" />
      <Step x0={590} y0={154} w={160} title="server sees 51.5 GB" sub="/admin/reliability" />
      {[170, 360, 560].map((x0) => <path key={x0} d={`M${x0} 180 L${x0 + 28} 180`} className={arrow} markerEnd="url(#arr2)" />)}
    </svg>
  );
}

/** Figure: ingest throughput and pauses before vs after the resize. */
function ThroughputFigure() {
  const rows = [
    { label: "Before (32Gi limit)", rate: 10, color: "fill-gray-400 dark:fill-faint", note: "9–11 docs/s · 88 pauses · median wait 7 min" },
    { label: "After (48Gi, in place)", rate: 21, color: "fill-accent", note: "21 docs/s · 0 pauses" },
  ];
  const max = 25, L = 180, W = 760;
  return (
    <svg viewBox={`0 0 ${W} 130`} className="h-auto w-full" role="img" aria-label="Ingest throughput before and after">
      {rows.map((r, i) => {
        const yy = 18 + i * 54;
        const w = (r.rate / max) * (W - L - 200);
        return (
          <g key={r.label}>
            <text x={L - 10} y={yy + 18} textAnchor="end" fontSize="12" className="fill-gray-700 dark:fill-ink">{r.label}</text>
            <rect x={L} y={yy} width={w} height="28" rx="6" className={r.color} />
            <text x={L + w + 8} y={yy + 19} fontSize="12" fontWeight="600" className="fill-gray-900 dark:fill-ink">{r.rate} docs/s</text>
            <text x={L + w + 80} y={yy + 19} fontSize="11" className="fill-gray-500 dark:fill-muted">{r.note}</text>
          </g>
        );
      })}
    </svg>
  );
}

/* ------------------------------------------------------------------ */
/* Post: leaving mock-384                                               */
/* ------------------------------------------------------------------ */

function LeavingMockPost() {
  return (
    <>
      <div className="grid gap-2.5 sm:grid-cols-4">
        <Stat label="Before" before="—" after="mock-384" />
        <Stat label="After" before="—" after="nomic@768" />
        <Stat label="Corpus" before="—" after="~8.3M docs" />
        <Stat label="Path" before="wipe PVC" after="admin migrate" />
      </div>
      <Prose>
        <p>
          For a long time the NebulaDB showcase told a quiet lie on its health chip:{" "}
          <C>model: mock-384</C>. Chat already talked to a real Ollama gateway. Vectors did not.
          Semantic search was a deterministic hash dressed up as an embedding space. Hybrid and exact
          lookup still worked; “find me something like this” did not mean anything.
        </p>
        <H3>Why we stayed on mock</H3>
        <p>
          The HNSW index is single-dimension. The on-disk snapshot stamps that dimension. Flip{" "}
          <C>NEBULA_EMBED_DIM</C> from 384 to 768 and the leader refuses to boot. Export/import
          copies <em>vectors</em>, so it cannot re-embed either. The only folklore path was wipe the
          PVC and reload Companies House from CSV — multi-day, multi-region, easy to get wrong, and
          the same trap waiting for the next model.
        </p>
        <H3>What we shipped</H3>
        <p>
          A first-class admin job: <C>POST /api/v1/admin/embed/migrate</C>. It streams every live
          document’s text to <C>$NEBULA_DATA_DIR/embed-migrate/docs.jsonl</C>, writes a{" "}
          <C>pending.json</C> with the target model and dim, then waits. You restart with the new
          embedder env (public gateway <C>nomic-embed-text</C> @ 768, <C>x-api-key</C> auth shared
          with chat). Boot sees the dim mismatch <em>and</em> a matching pending file, archives the
          old snapshot/WAL, opens empty, and a drain worker re-embeds from the jsonl with a durable
          cursor.
        </p>
        <p>
          Same path for a same-dim model swap. Progress is on{" "}
          <C>GET /api/v1/admin/embed/migrate</C>. Cancel between batches if you must. After the
          leader is done, followers and region-b take a fresh <C>.nsnap</C> via{" "}
          <C>bootstrap_region_mirror.sh</C> — XDCR still cannot invent compacted history.
        </p>
        <H3>What “forever” means here</H3>
        <p>
          The next embedder change is an API call and a restart, not a Slack thread of “remember that
          wipe script?”. Prod drain of ~8.3M docs through Ollama is still wall-clock long; the point
          is the job survives restarts and the runbook is short. Details live in{" "}
          <C>docs/runbooks/embed-migrate.md</C>.
        </p>
        <Callout tone="info" title="Deep link">
          Share this post as <C>#/blog/leaving-mock-384</C> on the showcase.
        </Callout>
      </Prose>
    </>
  );
}

/* ------------------------------------------------------------------ */
/* Post: 48Gi blog item                                                 */
/* ------------------------------------------------------------------ */

function BlogPost({ onOpen }: { onOpen: (slug: string) => void }) {
  return (
    <>
      <div className="grid gap-2.5 sm:grid-cols-4">
        <Stat label="Leader memory limit" before="32Gi" after="48Gi" />
        <Stat label="Pod restarts" before="—" after="0" />
        <Stat label="Ingest rate" before="~10/s" after="21/s" />
        <Stat label="Loader pauses" before="88" after="0" />
      </div>
      <Prose>
        <p>
          This week we loaded the UK Companies House register into the NebulaDB showcase cluster. The
          October 2026 snapshot has 5.7 million companies, 5.17 million of them active, and every one
          becomes a searchable document with a 384-dimension vector in the HNSW index.
        </p>
        <p>
          By the first million documents the production leader was in trouble. With no writes in flight,
          it reached <strong>34.1 GB of its 34.4 GB (32Gi) memory limit</strong>, and the server's own
          reliability monitor flagged memory as <C>critical</C>. One more spike and Kubernetes would have
          OOM-killed it. The last time that happened, the showcase served 504s for about 45 minutes while
          the leader replayed its snapshot.
        </p>
        <H3>The obvious fix would have caused the outage</H3>
        <p>
          The usual move is to edit <C>values-prod.yaml</C> and <C>helm upgrade</C>. But the leader
          deployment uses the <C>Recreate</C> strategy on a ReadWriteOnce volume, so any template change
          kills the pod first. A routine redeploy would have caused the same 45 minutes of downtime we
          were trying to avoid.
        </p>
        <H3>What we did: resize the running pod</H3>
        <p>
          Our k3s cluster runs Kubernetes 1.36, where in-place pod resize is generally available. A single{" "}
          <C>kubectl patch --subresource resize</C> raised the leader's memory limit from 32Gi to 48Gi.
          The kubelet updated the cgroup underneath the running process: no restart and no failover. The
          leader, its within-region follower and the uk-west-2 peer leader all stayed up. Seconds later,
          NebulaDB's <C>/admin/reliability</C> endpoint reported the new 51.5 GB ceiling and dropped back
          to <C>normal</C> mode.
        </p>
        <H3>What it bought us</H3>
        <p>
          Before the resize, the bulk loader had to pause 88 times to let memory recover, waiting a median
          of 7 minutes each time, and averaged about 10 docs/s. Since the resize it has run at
          <strong> 21 docs/s with zero pauses</strong>. Same hardware, same code, twice the ingest
          throughput, and zero downtime.
        </p>
        <p>
          We then committed the new limit to <C>values-prod.yaml</C> so the next deploy keeps it instead of
          quietly reverting it.
        </p>
        <H3>Update, 17 October: the whole register is in</H3>
        <p>
          48Gi was not the end of it. At about 2.75 million documents, the leader's periodic snapshot
          (every ~23 minutes, ~8 minutes long) was pushing an otherwise idle leader to 43–48 GB of its
          51.5 GB ceiling: snapshot peaks grow with the corpus. We repeated the same in-place resize twice,
          to <strong>64Gi</strong> and then <strong>96Gi</strong> (103.1 GB), and committed each value to
          the chart.
        </p>
        <p>
          With that headroom the loader finished the remaining 2.41 million companies in one 29.6-hour run
          at a steady 22–23 docs/s. The prod bucket now holds all <strong>5,166,057 active companies</strong>.
          The leader settles at 54–57 GB, and its restart count is still 0: the same process that started
          on 5 October served the showcase throughout all three resizes.
        </p>
        <Callout tone="info" title="Want the full story?">
          The long-form tech note covers where HNSW memory goes, the memory-aware loader, why we did not{" "}
          <C>helm upgrade</C>, the exact commands and checks, and the work that is still open.{" "}
          <button className="font-medium text-accent underline" onClick={() => onOpen("in-place-memory-resize-tech-note")}>
            Read the tech note →
          </button>
        </Callout>
      </Prose>
    </>
  );
}

/* ------------------------------------------------------------------ */
/* Post 2: long tech note                                               */
/* ------------------------------------------------------------------ */

const TOC = [
  ["tldr", "TL;DR"],
  ["workload", "1. The workload"],
  ["topology", "2. The topology"],
  ["memory", "3. Where the memory goes"],
  ["loader", "4. A memory-aware bulk loader"],
  ["incident", "5. The near-OOM"],
  ["options", "6. Options, and why not helm upgrade"],
  ["resize", "7. The in-place resize, step by step"],
  ["persist", "8. Making it stick: Helm values and drift"],
  ["results", "9. Results"],
  ["finish", "10. Update: 64Gi, 96Gi and the full register"],
  ["open", "11. What is still open"],
  ["checklist", "12. Runbook checklist"],
] as const;

function TechNote() {
  return (
    <div className="grid gap-6 lg:grid-cols-[1fr_220px]">
      <Prose>
        <H2 id="tldr">TL;DR</H2>
        <ul className="list-disc space-y-1 pl-5">
          <li>Bulk-loading about 1M UK Companies House records drove the prod leader to 34.1 / 34.4 GB, idle, with memory marked <C>critical</C>.</li>
          <li>A <C>helm upgrade</C> would have recreated the pod: about 45 minutes of cold snapshot replay and 504s.</li>
          <li>Instead we used Kubernetes 1.36 <strong>in-place pod resize</strong> to take the leader from 32Gi to 48Gi: restart count 0, no failover, multi-region topology untouched.</li>
          <li>Ingest throughput went from about 10 to 21 docs/s, and loader pauses went from 88 to 0.</li>
          <li>The limit is committed to <C>values-prod.yaml</C> so the next rollout keeps it. Reclaiming deleted-vector memory is still the real long-term fix.</li>
        </ul>

        <H2 id="workload">1. The workload</H2>
        <p>
          Companies House publishes the whole register as one CSV, <C>BasicCompanyDataAsOneFile</C>. The
          2026-10-01 file is 2.8 GB, with 5,704,712 rows and 55 columns. We loaded the 5,166,057
          companies with <C>CompanyStatus = Active</C> into the <C>companies_house</C> bucket. That bucket
          also holds per-company docs written by the live Companies House API integration (
          <C>{"{number}-profile"}</C>, <C>-officers</C>, <C>-psc</C>, <C>-filings</C>).
        </p>
        <p>Each CSV row becomes one document:</p>
        <Code title="one register document">{`{
  "id": "08209948-register",
  "text": "! LTD (company number 08209948) is a Private Limited Company registered
           with UK Companies House. Status: Active. Incorporated: 11/09/2012.
           Registered office: 9 PRINCES SQUARE, HARROGATE, ENGLAND, HG1 1ND.
           Nature of business (SIC): 99999 - Dormant Company. ...",
  "metadata": {
    "source": "ch_bulk_2026-10-01", "kind": "register_basic",
    "company_number": "08209948", "company_name": "! LTD",
    "status": "Active", "category": "Private Limited Company",
    "incorporation_date": "11/09/2012", "post_town": "HARROGATE",
    "postcode": "HG1 1ND", "sic_codes": ["99999 - Dormant Company"]
  }
}`}</Code>
        <p>
          The ID is deterministic (<C>{"{number}-register"}</C>), so re-sending a batch overwrites rather
          than duplicates. That property is what makes it safe to stop and resume the loader from any row.
          Documents go in through <C>POST /api/v1/bucket/companies_house/docs/bulk</C> in batches of 500
          (the server caps a batch at 1,000).
        </p>

        <H2 id="topology">2. The topology</H2>
        <Figure n={1} caption="Prod runs a leader on debworker00, a within-region follower that tails the leader's WAL, and a cross-region peer leader in uk-west-2. The showcase nginx pins Companies House routes to the leader, and the bulk loader writes there too. Only the leader's limit changed.">
          <TopologyFigure />
        </Figure>
        <p>
          All three NebulaDB pods are ordinary Deployments on our k3s cluster, managed by one Helm release
          (<C>nebuladb</C>, namespace <C>prod</C>). The resize touched only the leader.
        </p>

        <H2 id="memory">3. Where the memory goes</H2>
        <p>NebulaDB keeps its HNSW vector index fully in RAM. Per document, the resident cost is roughly:</p>
        <ul className="list-disc space-y-1 pl-5">
          <li><strong>The vector</strong>: 384 dimensions × 4 bytes = 1.5 KB.</li>
          <li><strong>Graph links</strong>: neighbour lists on each HNSW layer.</li>
          <li><strong>Text, metadata and the BM25 postings</strong> that hybrid search needs.</li>
          <li>
            <strong>Tombstones</strong>: deletes are soft. A deleted node keeps its arena slot, so resident
            memory only ever grows. That is also why "empty the bucket" does not give memory back; only a
            restart does.
          </li>
        </ul>
        <p>
          On top of that steady state there are transient peaks: the allocator holds freed pages for a
          while, and a snapshot adds about 5 GB at its peak. In the chart below, the line traces the
          trough (the steady-state footprint); the shaded band shows how far each 20k-doc window spiked
          above it.
        </p>
        <Figure n={2} caption="Leader memory across the first 1M documents, bucketed per 20k docs. Line: lowest reading in the bucket; band: lowest to highest. The trough rose from about 15 GB to about 21 GB (roughly 6 KB of steady-state memory per document), while write spikes reached the loader's pause threshold over and over. At 1M docs the leader hit 34.1 GB with nothing writing. Source: loader logs, /admin/reliability memory_used_bytes.">
          <MemoryChart />
        </Figure>

        <H2 id="loader">4. A memory-aware bulk loader</H2>
        <p>
          An early probe showed that batch-sized spikes would trip the hard limit long before the steady
          state did. So the loader reads the leader's memory before every batch and backs off: it pauses
          above a high-water mark, waits for memory to fall below a lower resume mark, and stops entirely
          if memory does not recover within a time budget. An unreadable gauge counts as "high", so it
          fails safe.
        </p>
        <Code title="load_ch.py: the guard that runs before every POST">{`mem = leader_mem_gb()        # GET /api/v1/admin/reliability → memory_used_bytes
if mem > args.max_mem_gb:    # pause threshold (25 → 27 → 40 GB over the run)
    waited = 0
    while mem > args.resume_mem_gb:
        if waited >= args.max_wait_s:
            raise SystemExit(f"ABORT ... resume_skip={row}")   # prints where to restart
        time.sleep(60); waited += 60
        mem = leader_mem_gb()
post(batch)                  # idempotent: ids are {company_number}-register`}</Code>
        <p>
          It worked. Across the first million documents the loader paused 88 times and never let the
          leader cross its limit. But the cost grew: the median pause was 7 minutes and the longest was
          41, which pulled throughput down to about 6–10 docs/s. Pausing was hiding the real problem: the
          leader simply did not have enough room.
        </p>

        <H2 id="incident">5. The near-OOM</H2>
        <p>
          At about 1,003,500 documents the loader hit its 60-minute budget and stopped. With no writes at
          all, the leader kept climbing anyway:
        </p>
        <Code title="GET /api/v1/admin/reliability (abridged)">{`{"mode":"memory_pressure",
 "levels":{"memory":"critical","disk":"ok","cpu":"ok"},
 "sample":{"memory_used_bytes":34100000000,"memory_limit_bytes":34359738368}}`}</Code>
        <p>
          NebulaDB's reliability monitor moves between <C>normal</C> and <C>memory_pressure</C> (and
          <C> cpu_pressure</C>) based on cgroup watermarks, and sheds load with a <C>503 service
          temporarily unavailable</C> while under pressure. That shedding protects reads, but it cannot
          shrink an index that is already resident. We had about 300 MB of headroom.
        </p>

        <H2 id="options">6. Options, and why not helm upgrade</H2>
        <Table
          head={["Option", "Downtime", "Effect"]}
          rows={[
            ["Delete / empty the bucket", "none", "No relief: deletes are tombstones, memory stays resident"],
            ["Trigger a snapshot to compact", "none", "Makes it worse: about +5 GB at peak, likely the OOM itself"],
            ["Restart the leader", "≈ 45 min of 504s", "Frees memory now, but returns to the same footprint after reload"],
            ["helm upgrade with a bigger limit", "≈ 45 min of 504s", "Strategy is Recreate on an RWO local-path PVC, so the pod is killed first"],
            ["In-place pod resize to 48Gi", "none", "Raises the cgroup limit under the running process"],
          ]}
        />
        <Figure n={3} caption="Top: a Helm rollout recreates the pod and pays for a full cold recovery. Bottom: an in-place resize changes only the cgroup, so the process, its in-memory index and its connections all survive.">
          <ResizeFlowFigure />
        </Figure>
        <p>
          The node had room: <C>debworker00</C> was using about 42 GB of its RAM, about 32% of the node.
          The follower and the region-b peer hold far smaller working sets, so they kept their 32Gi limits.
        </p>

        <H2 id="resize">7. The in-place resize, step by step</H2>
        <p>
          Kubernetes 1.36 (we run <C>v1.36.2+k3s1</C>) supports changing a running container's resources
          through the pod's <C>resize</C> subresource. Raising a memory limit needs no restart. The patch
          must target only the field being changed; a merge patch on the containers list fails with{" "}
          <C>resource requests cannot be removed</C>, so we used a JSON patch:
        </p>
        <Code title="1 · resize the running leader">{`# against the prod cluster context
POD=$(kubectl -n prod get pod \\
       -l app.kubernetes.io/name=nebuladb,app.kubernetes.io/component=server \\
       -o jsonpath='{.items[0].metadata.name}')   # leader only

kubectl -n prod patch pod "$POD" --subresource resize --type json -p \\
  '[{"op":"replace","path":"/spec/containers/0/resources/limits/memory","value":"48Gi"}]'`}</Code>
        <Code title="2 · verify the kubelet applied it, and nothing restarted">{`kubectl -n prod get pod "$POD" -o jsonpath=\\
'{.status.containerStatuses[0].resources.limits}{"\\n"}{.status.containerStatuses[0].restartCount}'
# {"cpu":"4","memory":"48Gi"}
# 0`}</Code>
        <Code title="3 · verify the database sees the new ceiling">{`curl -s https://showcase.nebuladb.net/api/v1/admin/reliability \\
  | jq '{mode, used: .sample.memory_used_bytes, limit: .sample.memory_limit_bytes}'
# { "mode": "normal", "used": 26200000000, "limit": 51539607552 }`}</Code>
        <Callout tone="ok" title="Check status, not spec">
          <C>spec.containers[].resources</C> changes the moment the patch is accepted.{" "}
          <C>status.containerStatuses[].resources</C> changes only once the kubelet has actually resized
          the cgroup. In our case both read 48Gi within seconds, and NebulaDB's own reading of the cgroup
          (51.5 GB = 48 GiB) confirmed it from inside the process.
        </Callout>

        <H2 id="persist">8. Making it stick: Helm values and drift</H2>
        <p>
          A resized pod drifts from its Deployment template. The next rollout, Helm rollback or{" "}
          <C>helm upgrade --reuse-values</C> would rebuild the pod from the template at 32Gi. So we
          committed the new limit to the chart's prod values. Merging to <C>main</C> deploys only to the
          int environment; prod deploys are a manual dispatch, so the commit itself restarts nothing.
        </p>
        <Code title="deploy/helm/nebuladb/values-prod.yaml">{`  resources:
    limits:
      cpu: "4"
-     memory: "32Gi"
+     memory: "48Gi"
    requests:
      cpu: "500m"
      memory: "8Gi"`}</Code>
        <p>
          The next planned prod deploy will recreate the pod at 48Gi. That one still pays for a cold
          recovery, but at a moment we choose, not one the OOM killer chooses.
        </p>

        <H2 id="results">9. Results</H2>
        <Figure n={4} caption="Bulk-ingest throughput into the leader, measured by the loader: averaged over the pre-resize runs, and over the first run after the resize.">
          <ThroughputFigure />
        </Figure>
        <Table
          head={["Metric", "Before", "After"]}
          rows={[
            ["Leader memory limit", "32Gi (34.4 GB)", "48Gi (51.5 GB)"],
            ["Peak memory / limit", "34.1 GB / 34.4 GB (99%)", "≈ 27 GB / 51.5 GB (52%)"],
            ["Reliability mode", "memory_pressure · memory critical", "normal"],
            ["Pod restarts for the change", "—", "0"],
            ["Downtime", "—", "0 s"],
            ["Bulk ingest rate", "≈ 10 docs/s", "21 docs/s"],
            ["Loader pauses (memory)", "88 (median 7 min)", "0"],
          ]}
        />
        <p>
          The performance gain is real but specific. Bulk ingest doubled because the leader no longer
          spends its time in <C>memory_pressure</C> shedding load and waiting for memory to recover. Query
          latency was not the bottleneck here, and we are not claiming a change in it.
        </p>

        <H2 id="finish">10. Update: 64Gi, 96Gi and the full register</H2>
        <p>
          The 48Gi limit carried the load to about 2.75 million register documents. By then the problem
          had moved: memory between writes was fine, but the periodic snapshot (every ~23 minutes, running
          ~8 minutes) added a spike that grows with the corpus, and an idle leader was touching 43–48 GB of
          51.5 GB. Our earlier estimate of ~5 GB for snapshot overhead was far too low at this size.
        </p>
        <p>
          We applied the same procedure twice more: 48Gi → 64Gi on 15 October, then 64Gi → 96Gi to give
          the final 2.4 million documents room for a projected ~53 GB settled plus ~30 GB of snapshot peak.{" "}
          <C>debworker00</C> has about 125 GiB allocatable, so 96Gi still leaves the node headroom. Each step
          was a single resize patch, verified the same way, and committed to <C>values-prod.yaml</C>.
        </p>
        <Table
          head={["Final run", "Value"]}
          rows={[
            ["Documents loaded", "2,412,057 (rows 2,754,001 – 5,166,057)"],
            ["Duration", "106,689 s ≈ 29.6 h"],
            ["Ingest rate", "22–23 docs/s throughout"],
            ["Loader pauses", "3, each 60–120 s, all from a briefly unreadable memory gauge"],
            ["Leader memory, settled at the end", "54–57 GB of 103.1 GB"],
            ["Highest loader reading", "64.3 GB (during a snapshot)"],
            ["Leader restarts across all three resizes", "0 (same pod since 5 October)"],
            ["companies_house bucket", "5,166,063 docs (5,166,057 register + 6 enrichment)"],
          ]}
        />
        <p>
          The loader's memory guard (pause at 78 GB, resume at 68 GB) never fired on a real reading. It
          treats an unreadable gauge as high, which accounts for all three pauses: cautious, and cheap.
        </p>

        <H2 id="open">11. What is still open</H2>
        <ul className="list-disc space-y-1 pl-5">
          <li>
            <strong>Tombstone reclamation.</strong> HNSW deletes never free their slots, so resident memory
            only grows. Extra RAM buys headroom, not a fix; compaction is the real fix.
          </li>
          <li>
            <strong>Footprint per doc.</strong> The full register fits, but only with a 96Gi leader.
            Quantised vectors, or keeping the register as SQL rows with only a subset embedded, would
            bring that back down.
          </li>
          <li>
            <strong>Semantic quality.</strong> Leaving <C>mock-384</C> is now an admin migrate job
            (Ollama <C>nomic-embed-text</C> @ 768). See the{" "}
            <button
              className="font-medium text-accent underline"
              onClick={() => {
                window.location.hash = "#/blog/leaving-mock-384";
              }}
            >
              leaving mock-384
            </button>{" "}
            post and <C>docs/runbooks/embed-migrate.md</C>.
          </li>
          <li>
            <strong>Follower sizing.</strong> If the follower is ever promoted, it has to fit the leader's
            working set, so its limit has to follow the leader's. It is still at 32Gi and has not caught
            up with the full register.
          </li>
        </ul>

        <H2 id="checklist">12. Runbook checklist</H2>
        <ol className="list-decimal space-y-1 pl-5">
          <li>Confirm the server version supports in-place resize (<C>kubectl version</C> ≥ 1.33; GA in our 1.36).</li>
          <li>Confirm node headroom: <C>kubectl top node &lt;node&gt;</C> has room for the new limit.</li>
          <li>Patch the <strong>limit only</strong> through <C>--subresource resize</C> with a JSON patch.</li>
          <li>Verify <C>status.containerStatuses[].resources</C> and <C>restartCount</C>, not just spec.</li>
          <li>Verify from inside the app (<C>/admin/reliability</C> <C>memory_limit_bytes</C>).</li>
          <li>Commit the same value to <C>values-&lt;env&gt;.yaml</C> before anyone runs Helm again.</li>
          <li>Raise followers or peers that may be promoted to the same size.</li>
        </ol>
      </Prose>

      <nav className="hidden lg:block">
        <div className="sticky top-4 card !p-4">
          <div className="eyebrow mb-2">On this page</div>
          <ul className="space-y-1.5 text-xs">
            {TOC.map(([id, label]) => (
              <li key={id}>
                <button
                  onClick={() => document.getElementById(id)?.scrollIntoView({ behavior: "smooth" })}
                  className="text-left text-gray-600 hover:text-black dark:text-muted dark:hover:text-ink"
                >
                  {label}
                </button>
              </li>
            ))}
          </ul>
        </div>
      </nav>
    </div>
  );
}

/* ------------------------------------------------------------------ */
/* Post: setting up a RAG app quickly with NebulaDB MCP                 */
/* ------------------------------------------------------------------ */

function UseCaseSwitcher() {
  const [id, setId] = useState<string>(GUIDE_BLUEPRINTS[0]);
  const bp = BLUEPRINTS[id];
  return (
    <figure className="my-2 space-y-3 rounded-lg border border-gray-200 bg-white p-4 dark:border-edge dark:bg-carbon-950">
      <div className="flex flex-wrap gap-1.5" role="tablist" aria-label="Use case">
        {GUIDE_BLUEPRINTS.map((b) => (
          <button
            key={b}
            role="tab"
            aria-selected={b === id}
            onClick={() => setId(b)}
            className={`rounded-full border px-3 py-1 text-xs font-medium transition-colors ${
              b === id
                ? "border-accent bg-accent/10 text-accent"
                : "border-gray-200 text-gray-600 hover:border-gray-400 dark:border-edge dark:text-muted"
            }`}
          >
            {BLUEPRINTS[b].label}
          </button>
        ))}
      </div>
      <p className="text-sm text-gray-700 dark:text-gray-300">{bp.pitch}</p>
      <RagArchitectureDiagram bp={bp} />
      <IntentTable bp={bp} />
      {bp.notes && (
        <ul className="list-disc space-y-1 pl-5 text-xs text-gray-600 dark:text-muted">
          {bp.notes.map((n) => <li key={n}>{n}</li>)}
        </ul>
      )}
      <figcaption className="text-xs leading-relaxed text-gray-500 dark:text-muted">
        <span className="font-semibold text-gray-700 dark:text-ink">Figure 1.</span> One architecture, five
        businesses. Only the labels change: the client, the knowledge you ingest, the system of record, the
        domain API and who the human in the loop is. Blue boxes are NebulaDB; white boxes are your
        application; amber is a person.
      </figcaption>
    </figure>
  );
}

function RagGuidePost() {
  return (
    <div className="space-y-6">
      <UseCaseSwitcher />
      <Prose>
        <p>
          Most RAG demos stop at "embed some PDFs and ask a question". Production apps need more around that
          core: authentication, guardrails on the way in and out, a cache so popular questions do not pay for
          an LLM call, a router that sends exact questions (price, stock, a balance) to the system of record
          instead of the model, a way to keep the index fresh, and a person for the decisions software should
          not make alone.
        </p>
        <p>
          Figure 1 is that architecture. This note shows which parts NebulaDB gives you, which you build, and
          how to stand up the NebulaDB parts in an afternoon by driving them from Claude through the NebulaDB
          MCP server.
        </p>

        <H2 id="who">1. Who provides what</H2>
        <Table
          head={["Stage", "Provided by", "How"]}
          rows={[
            ["API gateway", "NebulaDB", "Bearer API keys (NEBULA_API_KEYS) and per-key rate limiting on the REST API"],
            ["Input guardrails", "Your app", "Prompt-injection and topic checks, redaction of account numbers and personal data"],
            ["Semantic cache", "NebulaDB", "A bucket of answered questions, looked up by similarity before any LLM call"],
            ["Router (intent)", "Your app or an agent", "Classify the request, then call retrieval, SQL, a domain API or a person"],
            ["RAG retrieval", "NebulaDB", "Vector + BM25 hybrid search and semantic_match() in SQL with metadata filters"],
            ["Ingestion", "NebulaDB", "insert_document chunks and embeds server-side; re-using a doc_id upserts"],
            ["CDC", "NebulaDB (crate)", "nebula-cdc tails the WAL and hands each write to a webhook or JSONL consumer"],
            ["LLM", "Configured provider", "/rag/answer grounds the configured model on the retrieved context and cites it"],
            ["Output guardrails", "Your app", "No personal data, no invented numbers, citations present"],
            ["Human in the loop", "A person", "Approvals your business or the law says software must not make alone"],
          ]}
        />
        <Callout tone="info" title="Be clear about the boundary">
          NebulaDB is the retrieval, cache and ingestion layer. It does not ship guardrails or an intent
          router, and you should not let it pretend to: those encode your business rules and belong in your
          code, where they can be tested.
        </Callout>

        <H2 id="run">2. Run NebulaDB and the MCP server</H2>
        <p>
          <C>nebula-mcp</C> is a Model Context Protocol server that turns every MCP tool call into a REST call
          on NebulaDB, forwarding the caller's bearer token, so an agent gets exactly the permissions of its
          API key and nothing more.
        </p>
        <Code title="local: everything, including nebula-mcp">{`./scripts/start.sh            # server, Ollama, showcase; nebula-mcp behind the showcase at /mcp
# or just the two binaries:
cargo run --release -p nebula-server                       # REST on :8080
NEBULA_MCP_UPSTREAM_URL=http://localhost:8080 \\
  cargo run --release -p nebula-mcp                        # MCP on :8090/mcp`}</Code>
        <Code title="connect Claude Code to it">{`claude mcp add --transport http nebuladb http://127.0.0.1:8090/mcp
# with start.sh, use the showcase URL it prints instead: http://localhost:<port>/mcp`}</Code>
        <p>
          The tools you will use for a RAG app are <C>insert_document</C>, <C>semantic_search</C>,{" "}
          <C>execute_sql</C>, <C>answer_question</C>, <C>get_document</C>, <C>delete_document</C> and{" "}
          <C>list_buckets</C>. <C>remember</C> and <C>recall</C> add per-user long-term memory, and the ops
          tools (<C>cluster_health</C>, <C>reliability_status</C>, <C>slow_queries</C>) help once you are live.
        </p>

        <H2 id="ingest">3. Load the knowledge</H2>
        <p>
          A bucket is created by its first write. Put anything you will filter on into metadata, because
          filters in SQL are exact while the text is matched by meaning. Ask Claude to load your files, or call
          the tool directly:
        </p>
        <Code title="MCP · insert_document (estate agent listing)">{`{
  "bucket": "property_listings",
  "doc_id": "LST-101",
  "text": "3-bed terrace in Bristol, £465,000, EPC C. South-facing garden, loft room, 8 min walk to Temple Meads.",
  "metadata": { "area": "Bristol", "price_gbp": 465000, "bedrooms": 3, "type": "terrace", "epc": "C" }
}`}</Code>
        <p>
          Use a stable business key as <C>doc_id</C> (a SKU, policy number, listing ID, transaction ID).
          Re-running the load then updates documents in place instead of duplicating them, which makes it
          safe to schedule.
        </p>

        <H2 id="retrieve">4. Retrieve: meaning plus hard filters</H2>
        <p>
          <C>semantic_search</C> is enough for "find things like this". When the user also has hard
          constraints, put both in one SQL statement so the filters are applied exactly:
        </p>
        <Code title="MCP · execute_sql (buyer brief + budget)">{`SELECT * FROM property_listings
WHERE semantic_match(text, 'quiet family home with a garden near good schools')
  AND price_gbp <= 500000
  AND bedrooms >= 3
LIMIT 10`}</Code>
        <p>
          Set <C>hybrid: true</C> on <C>semantic_search</C> when exact words matter as much as meaning: clause
          names in contracts, product codes, merchant names on a bank statement.
        </p>

        <H2 id="answer">5. Answer with citations</H2>
        <Code title="MCP · answer_question (insurance)">{`{ "query": "Is accidental damage to a laptop covered away from home?",
  "bucket": "policy_docs", "top_k": 5, "hybrid": true }`}</Code>
        <p>
          The response carries the answer and the context it was grounded on. Show those citations to the
          user, and have your output guardrail reject an answer that has none.
        </p>

        <H2 id="cache">6. Add a semantic cache</H2>
        <p>
          Before calling the LLM, look the question up in a cache bucket. If a previously answered question
          is close enough, return its answer; otherwise answer, then store the new pair.
        </p>
        <Code title="cache flow (your router, pseudocode)">{`hit = semantic_search(query, bucket="llm_semantic_cache", top_k=1)
if hit and hit.similarity >= 0.85:          # tune per app; the threshold is the whole policy
    return hit.metadata.answer
ans = answer_question(query, bucket=SOURCE_BUCKET)
insert_document(bucket="llm_semantic_cache", doc_id=hash(query), text=query,
                metadata={"answer": ans.answer, "source_ids": ans.context_ids})`}</Code>
        <p>
          The <em>Semantic cache</em> demo in the sidebar lets you move the threshold and watch hits turn into
          misses. Never cache answers that depend on the user (their order, their policy, their balance): route
          those around the cache.
        </p>

        <H2 id="fresh">7. Keep it fresh with CDC</H2>
        <p>
          A cached answer is only as good as the documents behind it. Store the source document IDs with each
          cached answer, and when a source document changes, delete the cached answers that cite it.
        </p>
        <p>
          <C>nebula-cdc</C> provides this as a stream: it subscribes to the write-ahead log and hands every
          committed write to a consumer (a webhook POST or a JSONL file). It ships as a Rust crate and is not
          yet switched on in the stock server, so until it is, the simplest correct approach is to invalidate
          the cache from the same job that writes the source document.
        </p>

        <H2 id="guard">8. Guardrails, routing and the human in the loop</H2>
        <ul className="list-disc space-y-1 pl-5">
          <li>
            <strong>Route exact questions away from the model.</strong> Prices, stock, balances, claim status
            and tax totals come from the system of record. The LLM explains; it does not supply numbers.
          </li>
          <li>
            <strong>Filter before you generate.</strong> Pass the user's entitlements (their policy, their
            matter, their tenant) as SQL filters, so retrieval never returns a document they may not see.
          </li>
          <li>
            <strong>Make hand-off a first-class route.</strong> Payouts, legal advice, viewings and tax
            submissions go to a person with the draft and its evidence attached.
          </li>
        </ul>

        <H2 id="tax">9. Worked example: bank transactions to a Self Assessment return</H2>
        <p>
          The HMRC use case shows every box in Figure 1 earning its place. A sole trader connects their
          business bank account; the goal is a draft Self Assessment return they only have to check.
        </p>
        <H3>Ingest every transaction</H3>
        <Code title="MCP · insert_document (one bank transaction)">{`{
  "bucket": "bank_transactions",
  "doc_id": "txn-2026-04-07-0012",
  "text": "07/04/2026 SCREWFIX DIRECT card payment -£86.40",
  "metadata": { "tax_year": "2026-27", "amount_gbp": -86.40, "merchant": "SCREWFIX",
                "category": "", "reviewed": "no" }
}`}</Code>
        <H3>Categorise from the nearest reviewed transactions</H3>
        <Code title="MCP · execute_sql">{`SELECT * FROM bank_transactions
WHERE semantic_match(text, 'SCREWFIX DIRECT card payment')
  AND reviewed = 'yes'
LIMIT 5`}</Code>
        <p>
          If the reviewed neighbours agree on a category, apply it. If they disagree, or there are none (a new
          merchant, a payment that might be personal), the transaction goes to the review queue instead of
          being guessed. Every decision the person makes becomes a new reviewed example, so the queue shrinks
          month by month. The merchant-to-category cache answers repeat merchants without any search at all.
        </p>
        <H3>Answer "is this allowable?" from HMRC guidance</H3>
        <p>
          Ingest the HMRC guidance you rely on into <C>hmrc_guidance</C> and use <C>answer_question</C> with
          citations, so the explanation shown to the user points at the guidance it came from.
        </p>
        <H3>Totals come from the ledger, not the model</H3>
        <p>
          The return's figures are sums over the categorised rows in your ledger, the system of record. Do not
          ask the LLM to add up, and do not use NebulaDB SQL aggregates for this: in NebulaDB an aggregate runs
          over a semantic match's results, which is right for analytics over a relevant set but not for a total
          that has to include every transaction.
        </p>
        <Callout tone="warn" title="Automate the work, not the declaration">
          The software can categorise, total and draft the return, and submit it through HMRC's Making Tax
          Digital APIs. The taxpayer is still the one declaring it correct, so the submit step stays behind an
          explicit approval by the taxpayer or their accountant, with the evidence for each figure attached.
        </Callout>

        <H2 id="checklist">10. Checklist</H2>
        <ol className="list-decimal space-y-1 pl-5">
          <li>One bucket per corpus; stable business keys as <C>doc_id</C>; filterable fields in metadata.</li>
          <li>Run <C>nebula-mcp</C> with a least-privilege API key for the agent.</li>
          <li>Retrieve with <C>semantic_match</C> plus exact filters; turn on <C>hybrid</C> for exact terms.</li>
          <li>Answer with citations, and reject answers without them.</li>
          <li>Cache by similarity, never per-user answers, and invalidate on source changes.</li>
          <li>Route numbers to the system of record and decisions to a person.</li>
        </ol>
        <p>
          Each industry demo in the sidebar now has a <em>Production architecture</em> panel showing this
          diagram for its own use case.
        </p>
      </Prose>
    </div>
  );
}
