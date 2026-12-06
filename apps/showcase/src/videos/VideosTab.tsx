/**
 * Video library: #/videos (search, topics, tags, "Start here") and
 * #/videos/<slug>[?t=seconds] (player with chapters, captions, transcript,
 * up next, related, and a link into the live demo).
 *
 * Videos are self-hosted MP4s (public/videos, public/tours), so nothing
 * loads from a third party. The pixel (px.js) reports plays per <video
 * title>, which the Engagement tab shows.
 */
import { useEffect, useMemo, useRef, useState } from "react";
import {
  TOPICS,
  VIDEOS,
  allTags,
  featured,
  findVideo,
  mmss,
  related,
  searchScore,
  upNext,
  videoHref,
  type TopicId,
  type Video,
} from "./catalog";

interface Route {
  slug: string | null;
  t: number;
  q: string;
  topic: TopicId | "";
  tag: string;
}

function parseHash(): Route {
  const h = window.location.hash;
  const [path, query = ""] = h.replace(/^#\/videos\/?/, "").split("?");
  const p = new URLSearchParams(query);
  const slug = path && findVideo(decodeURIComponent(path)) ? decodeURIComponent(path) : null;
  const topic = (p.get("topic") ?? "") as TopicId | "";
  return {
    slug,
    t: Math.max(0, Number(p.get("t")) || 0),
    q: p.get("q") ?? "",
    topic: TOPICS.some((x) => x.id === topic) ? topic : "",
    tag: p.get("tag") ?? "",
  };
}

function libraryHash(r: Pick<Route, "q" | "topic" | "tag">) {
  const p = new URLSearchParams();
  if (r.q) p.set("q", r.q);
  if (r.topic) p.set("topic", r.topic);
  if (r.tag) p.set("tag", r.tag);
  const s = p.toString();
  return `#/videos${s ? `?${s}` : ""}`;
}

export function VideosTab() {
  const [route, setRoute] = useState<Route>(parseHash);
  useEffect(() => {
    const on = () => setRoute(parseHash());
    window.addEventListener("hashchange", on);
    return () => window.removeEventListener("hashchange", on);
  }, []);
  const video = route.slug ? findVideo(route.slug) : undefined;
  return video ? <VideoPage key={video.slug} v={video} start={route.t} /> : <Library route={route} />;
}

/* ------------------------------ library ------------------------------ */

function Library({ route }: { route: Route }) {
  const [q, setQ] = useState(route.q);
  useEffect(() => setQ(route.q), [route.q]);
  const go = (r: Partial<Route>) => {
    window.location.hash = libraryHash({ q: route.q, topic: route.topic, tag: route.tag, ...r });
  };
  const filtering = !!(route.q || route.topic || route.tag);
  const results = useMemo(() => {
    let list = VIDEOS.filter((v) => (!route.topic || v.topic === route.topic) && (!route.tag || v.tags.includes(route.tag)));
    if (route.q) {
      list = list
        .map((v) => ({ v, s: searchScore(v, route.q) }))
        .filter((x) => x.s > 0)
        .sort((a, b) => b.s - a.s)
        .map((x) => x.v);
    }
    return list;
  }, [route.q, route.topic, route.tag]);
  const totalMin = Math.round(VIDEOS.reduce((n, v) => n + v.duration, 0) / 60);
  const counts = useMemo(
    () => Object.fromEntries(TOPICS.map((t) => [t.id, VIDEOS.filter((v) => v.topic === t.id).length])),
    []
  );

  return (
    <div className="space-y-8">
      <header className="card !p-6 bg-gradient-to-br from-white to-gray-50 dark:from-carbon-900 dark:to-carbon-950">
        <div className="eyebrow">
          {VIDEOS.length} videos · {totalMin} minutes · narrated, with chapters and captions
        </div>
        <h1 className="mt-2 break-words text-2xl font-semibold tracking-tight text-gray-900 dark:text-ink sm:text-3xl">
          See every NebulaDB demo in action
        </h1>
        <p className="mt-2 max-w-3xl text-sm leading-relaxed text-gray-600 dark:text-muted">
          Short walkthroughs recorded on a live NebulaDB cluster with real embeddings: a semantic cache for LLM
          prompts, vector search, SQL with <code className="font-mono">semantic_match</code>, hybrid search, RAG
          and agents, and complete apps for a dozen kinds of business. Every video links to the demo so you can try
          it yourself.
        </p>
        <form
          className="mt-4 flex gap-2"
          onSubmit={(e) => {
            e.preventDefault();
            go({ q: q.trim() });
          }}
        >
          <input
            type="search"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            placeholder="Search videos: semantic cache, fraud, SQL, insurance…"
            aria-label="Search videos"
            className="code-input flex-1 !text-sm"
          />
          <button className="btn" type="submit">
            Search
          </button>
        </form>
      </header>

      <div className="flex flex-wrap gap-1.5" role="group" aria-label="Topics">
        <Chip active={!route.topic} onClick={() => go({ topic: "" })}>
          All <span className="opacity-60">{VIDEOS.length}</span>
        </Chip>
        {TOPICS.filter((t) => counts[t.id]).map((t) => (
          <Chip key={t.id} active={route.topic === t.id} onClick={() => go({ topic: route.topic === t.id ? "" : t.id })}>
            {t.id} <span className="opacity-60">{counts[t.id]}</span>
          </Chip>
        ))}
      </div>

      {filtering ? (
        <section className="space-y-3">
          <div className="flex flex-wrap items-center gap-2 text-sm">
            <span className="text-gray-600 dark:text-muted">
              {results.length} {results.length === 1 ? "video" : "videos"}
              {route.q && <> matching “{route.q}”</>}
              {route.tag && <> tagged “{route.tag}”</>}
              {route.topic && <> in {route.topic}</>}
            </span>
            <button className="btn-secondary !text-xs" onClick={() => go({ q: "", topic: "", tag: "" })}>
              Clear
            </button>
          </div>
          {route.topic && !route.q && !route.tag && (
            <p className="text-sm text-gray-600 dark:text-muted">{TOPICS.find((t) => t.id === route.topic)?.lead}</p>
          )}
          {results.length === 0 ? (
            <p className="text-sm text-gray-500 dark:text-muted">Nothing matches. Try a shorter word or another topic.</p>
          ) : (
            <Grid videos={results} />
          )}
        </section>
      ) : (
        <>
          {featured.length > 0 && (
            <section className="space-y-3">
              <h2 className="text-lg font-semibold text-gray-900 dark:text-ink">Start here</h2>
              <Grid videos={featured} />
            </section>
          )}
          {TOPICS.filter((t) => counts[t.id]).map((t) => (
            <section key={t.id} className="space-y-3">
              <div className="flex items-baseline justify-between gap-3">
                <div>
                  <h2 className="text-lg font-semibold text-gray-900 dark:text-ink">{t.id}</h2>
                  <p className="text-sm text-gray-600 dark:text-muted">{t.lead}</p>
                </div>
                <button className="shrink-0 text-xs font-medium text-accent" onClick={() => go({ topic: t.id })}>
                  All {counts[t.id]} →
                </button>
              </div>
              <Grid videos={VIDEOS.filter((v) => v.topic === t.id)} />
            </section>
          ))}
        </>
      )}

      <section className="space-y-2">
        <h2 className="eyebrow">Popular tags</h2>
        <div className="flex flex-wrap gap-1.5">
          {allTags.slice(0, 40).map(({ tag, count }) => (
            <Chip key={tag} active={route.tag === tag} small onClick={() => go({ tag: route.tag === tag ? "" : tag })}>
              {tag} <span className="opacity-60">{count}</span>
            </Chip>
          ))}
        </div>
      </section>
    </div>
  );
}

function Chip({
  active,
  small,
  onClick,
  children,
}: {
  active: boolean;
  small?: boolean;
  onClick: () => void;
  children: React.ReactNode;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      aria-pressed={active}
      className={`rounded-full border ${small ? "px-2 py-0.5 text-[11px]" : "px-3 py-1 text-xs"} transition-colors ${
        active
          ? "border-accent text-accent bg-accent/10"
          : "border-gray-200 dark:border-edge text-gray-600 dark:text-muted hover:border-accent/60"
      }`}
    >
      {children}
    </button>
  );
}

function Grid({ videos }: { videos: Video[] }) {
  return (
    <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
      {videos.map((v) => (
        <Card key={v.slug} v={v} />
      ))}
    </div>
  );
}

function Card({ v }: { v: Video }) {
  return (
    <a
      href={videoHref(v.slug)}
      className="group block overflow-hidden rounded-lg border border-gray-200 bg-white transition-colors hover:border-accent/60 dark:border-edge dark:bg-carbon-900"
    >
      <div className="relative aspect-video bg-carbon-950">
        <img src={v.poster} alt="" loading="lazy" className="absolute inset-0 h-full w-full object-cover opacity-90 group-hover:opacity-100" />
        <span className="absolute inset-0 flex items-center justify-center">
          <span className="flex h-12 w-12 items-center justify-center rounded-full bg-black/60 text-xl text-white ring-1 ring-white/30 transition-transform group-hover:scale-110">
            ▶
          </span>
        </span>
        <span className="absolute bottom-2 right-2 rounded bg-black/75 px-1.5 py-0.5 font-mono text-[11px] text-white">
          {mmss(v.duration)}
        </span>
      </div>
      <div className="p-3">
        <div className="eyebrow">{v.topic}</div>
        <h3 className="mt-1 text-sm font-semibold leading-snug text-gray-900 dark:text-ink">{v.title}</h3>
        <p className="mt-1 line-clamp-2 text-xs leading-relaxed text-gray-600 dark:text-muted">{v.summary}</p>
      </div>
    </a>
  );
}

/* ------------------------------ video page ------------------------------ */

function VideoPage({ v, start }: { v: Video; start: number }) {
  const ref = useRef<HTMLVideoElement>(null);
  const [now, setNow] = useState(start);
  const [copied, setCopied] = useState(false);
  const next = upNext(v);
  const more = related(v);

  useEffect(() => {
    document.querySelector("main")?.scrollTo({ top: 0 });
  }, [v.slug]);

  // ?t= deep links (from chapters or shared links) seek the player.
  useEffect(() => {
    const el = ref.current;
    if (!el || !start) return;
    const seek = () => {
      el.currentTime = start;
    };
    if (el.readyState >= 1) seek();
    else el.addEventListener("loadedmetadata", seek, { once: true });
  }, [start]);

  const seekTo = (t: number) => {
    const el = ref.current;
    if (!el) return;
    el.currentTime = t;
    void el.play().catch(() => {});
    history.replaceState(null, "", videoHref(v.slug, t));
  };
  const current = [...v.chapters].reverse().find((c) => c.t <= now + 0.5);
  const demoHref = v.hash ?? (v.tab ? `#/tab/${v.tab}` : null);
  const share = async () => {
    const url = `${window.location.origin}${window.location.pathname}${videoHref(v.slug, Math.floor(now) || undefined)}`;
    try {
      await navigator.clipboard.writeText(url);
      setCopied(true);
      setTimeout(() => setCopied(false), 1800);
    } catch {
      window.prompt("Copy this link", url);
    }
  };

  return (
    <article className="space-y-6">
      <a href="#/videos" className="btn-secondary !text-xs inline-block">
        ← All videos
      </a>

      <div className="grid gap-6 lg:grid-cols-[minmax(0,1fr)_18rem]">
        <div className="space-y-4">
          <div className="overflow-hidden rounded-lg border border-gray-200 bg-black dark:border-edge">
            <video
              ref={ref}
              src={v.src}
              poster={v.poster}
              title={v.title}
              controls
              playsInline
              preload="metadata"
              className="aspect-video w-full"
              onTimeUpdate={(e) => setNow(e.currentTarget.currentTime)}
            >
              {v.captions && <track kind="captions" src={v.captions} srcLang="en-GB" label="English (UK)" />}
            </video>
          </div>
          <header>
            <div className="eyebrow">
              {v.topic} · {mmss(v.duration)}
              {current && v.chapters.length > 1 && <> · now: {current.title}</>}
            </div>
            <h1 className="mt-1.5 break-words text-2xl font-semibold tracking-tight text-gray-900 dark:text-ink">{v.title}</h1>
            <p className="mt-2 max-w-3xl text-sm leading-relaxed text-gray-600 dark:text-muted">{v.summary}</p>
          </header>
          <div className="flex flex-wrap gap-2">
            {demoHref && (
              <a href={demoHref} className="btn">
                Try this demo live →
              </a>
            )}
            <button className="btn-secondary" onClick={() => void share()}>
              {copied ? "Link copied" : "Copy link"}
            </button>
          </div>
          {v.tags.length > 0 && (
            <div className="flex flex-wrap gap-1.5">
              {v.tags.map((t) => (
                <a
                  key={t}
                  href={libraryHash({ q: "", topic: "", tag: t })}
                  className="rounded-full border border-gray-200 px-2 py-0.5 text-[11px] text-gray-600 hover:border-accent/60 dark:border-edge dark:text-muted"
                >
                  {t}
                </a>
              ))}
            </div>
          )}
          {v.transcript && (
            <details className="card !p-4">
              <summary className="cursor-pointer text-sm font-medium text-gray-900 dark:text-ink">Transcript</summary>
              <div className="mt-3 space-y-3 text-sm leading-relaxed text-gray-700 dark:text-gray-300">
                {v.transcript.split("\n\n").map((p, i) => (
                  <p key={i}>{p}</p>
                ))}
              </div>
            </details>
          )}
        </div>

        <aside className="space-y-5">
          {v.chapters.length > 1 && (
            <section>
              <h2 className="eyebrow mb-2">Chapters</h2>
              <ol className="space-y-1">
                {v.chapters.map((c) => {
                  const on = current?.t === c.t;
                  return (
                    <li key={c.t}>
                      <button
                        onClick={() => seekTo(c.t)}
                        aria-current={on ? "true" : undefined}
                        className={`flex w-full items-baseline gap-3 rounded-md px-2 py-1.5 text-left text-sm transition-colors ${
                          on
                            ? "bg-accent/10 text-accent"
                            : "text-gray-700 hover:bg-gray-100 dark:text-gray-300 dark:hover:bg-carbon-800"
                        }`}
                      >
                        <span className="w-10 shrink-0 font-mono text-xs opacity-70">{mmss(c.t)}</span>
                        <span>{c.title}</span>
                      </button>
                    </li>
                  );
                })}
              </ol>
            </section>
          )}
          {next && next.slug !== v.slug && (
            <section>
              <h2 className="eyebrow mb-2">Up next</h2>
              <MiniCard v={next} />
            </section>
          )}
          {more.length > 0 && (
            <section>
              <h2 className="eyebrow mb-2">More like this</h2>
              <div className="space-y-2">
                {more.map((o) => (
                  <MiniCard key={o.slug} v={o} />
                ))}
              </div>
            </section>
          )}
        </aside>
      </div>
    </article>
  );
}

function MiniCard({ v }: { v: Video }) {
  return (
    <a
      href={videoHref(v.slug)}
      className="flex gap-3 rounded-md p-1.5 transition-colors hover:bg-gray-100 dark:hover:bg-carbon-800"
    >
      <span className="relative w-28 shrink-0 overflow-hidden rounded bg-carbon-950 aspect-video">
        <img src={v.poster} alt="" loading="lazy" className="absolute inset-0 h-full w-full object-cover" />
        <span className="absolute bottom-1 right-1 rounded bg-black/75 px-1 font-mono text-[10px] text-white">
          {mmss(v.duration)}
        </span>
      </span>
      <span className="min-w-0">
        <span className="block text-xs font-medium leading-snug text-gray-900 dark:text-ink">{v.title}</span>
        <span className="mt-0.5 block text-[11px] text-gray-500 dark:text-muted">{v.topic}</span>
      </span>
    </a>
  );
}
