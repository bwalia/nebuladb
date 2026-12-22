#!/usr/bin/env node
/**
 * nebuladb.net blog builder — dependency-free (Node 18+), no npm install.
 *
 * Posts stay hand-written HTML (website/blog/<slug>.html). Each post carries
 * its metadata in a JSON block in <head>:
 *
 *   <script type="application/json" id="blog-post-meta">
 *   { "title": "…", "date": "2026-11-19", "category": "Ops",
 *     "tags": ["Kubernetes", "Storage"], "excerpt": "HTML allowed" }
 *   </script>
 *
 * Running this script (idempotent):
 *   - gives every H2/H3 inside <!-- blog:body --> a stable id (existing ids kept)
 *   - rewrites the shared sidebar between <!-- blog:sidebar --> markers and the
 *     mobile "On this page" block between <!-- blog:toc-mobile --> markers
 *     (a post still in the old `<article class="section post"><div class="wrap">`
 *     shape is migrated to the two-column layout automatically)
 *   - rewrites the index cards between <!-- blog:cards --> markers in index.html
 *   - writes archive pages: archive/, archive/<yyyy>/, archive/<yyyy>/<mm>/,
 *     archive/week/<yyyy-mm-dd>/ (Monday-start weeks, UTC), paginated page/<n>/
 *   - writes posts.json (the post index) and the /blog/ entries of ../sitemap.xml
 *
 * Usage:
 *   node website/blog/build-blog.mjs           # write
 *   node website/blog/build-blog.mjs --check   # exit 1 if any output is stale
 *   BLOG_BUILD_DATE=2026-12-15 node …          # pin "This week / This month"
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  buildArchiveTree,
  currentPeriods,
  formatDayShort,
  monthName,
  parseDate,
  recentWeeks,
  relatedPosts,
  relatedSitePages,
  slugifyHeadings,
  weeksWithPosts,
} from "./blog-archive.mjs";

const BLOG_DIR = path.dirname(fileURLToPath(import.meta.url));
const SITE_DIR = path.resolve(BLOG_DIR, "..");
const CONFIG = JSON.parse(fs.readFileSync(path.join(BLOG_DIR, "blog.config.json"), "utf8"));
const SITE_URL = CONFIG.siteUrl.replace(/\/$/, "");
const BLOG = CONFIG.blogPath || "/blog/";
const PAGE_SIZE = CONFIG.archivePageSize || 20;
const CHECK = process.argv.includes("--check");

const META_RE = /<script type="application\/json" id="blog-post-meta">([\s\S]*?)<\/script>/;
const MONTHS_SHORT = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"];
const CHEVRON = `<svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true"><path d="M9 6l6 6-6 6" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/></svg>`;

function esc(s) {
  return String(s ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function plural(n) {
  return `${n} post${n === 1 ? "" : "s"}`;
}

function formatLong(iso) {
  const d = parseDate(iso);
  return d.toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
}

// ── load ────────────────────────────────────────────────────────────────────

function loadPosts() {
  const posts = [];
  for (const f of fs.readdirSync(BLOG_DIR).sort()) {
    if (!f.endsWith(".html") || f === "index.html") continue;
    const file = path.join(BLOG_DIR, f);
    const html = fs.readFileSync(file, "utf8");
    const m = html.match(META_RE);
    if (!m) {
      console.warn(`skip ${f}: no <script type="application/json" id="blog-post-meta"> block`);
      continue;
    }
    const meta = JSON.parse(m[1]);
    if (!meta.title || !parseDate(meta.date)) throw new Error(`${f}: blog-post-meta needs "title" and a valid "date"`);
    if (meta.draft) continue;
    const slug = f.replace(/\.html$/, "");
    posts.push({
      file,
      html,
      slug,
      url: `${BLOG}${slug}.html`,
      title: meta.title,
      published_at: meta.date,
      category: meta.category || "",
      categories: meta.category ? [meta.category] : [],
      tags: meta.tags || [],
      excerpt: meta.excerpt || "",
    });
  }
  return posts.sort((a, b) => b.published_at.localeCompare(a.published_at) || a.slug.localeCompare(b.slug));
}

// ── sidebar components ──────────────────────────────────────────────────────

const count = (n) => `<span class="sb-count" aria-label="${plural(n)}">${n}</span>`;

function tocList(toc) {
  return `<ul class="toc-list">${toc
    .map((h) => `<li class="toc-l${h.level}"><a href="#${esc(h.id)}">${esc(h.text)}</a></li>`)
    .join("")}</ul>`;
}

function archiveTree(ctx, active = {}) {
  const { week: wk, month: mo } = ctx.periods;
  const weekLink = wk.count ? `<a href="${BLOG}archive/week/${wk.start}/">${esc(wk.label)}</a>` : `<span>${esc(wk.label)}</span>`;
  const monthLink = mo.count ? `<a href="${BLOG}archive/${mo.year}/${mo.mm}/">${esc(mo.label)}</a>` : `<span>${esc(mo.label)}</span>`;
  const years = ctx.tree
    .map((y) => {
      const open = y.year === active.year;
      const id = `sb-year-${y.year}`;
      const yCur = open && !active.month && active.page ? ' aria-current="page"' : "";
      const months = y.months
        .map((m) => {
          const on = open && m.month === active.month;
          const cur = on ? (active.page ? ' aria-current="page"' : ' aria-current="true"') : "";
          return `<li class="sb-row${on ? " is-active" : ""}"><a href="${BLOG}archive/${y.year}/${m.mm}/"${cur}>${esc(monthName(m.month))}</a>${count(m.count)}</li>`;
        })
        .join("");
      return `<li class="sb-year${open ? " is-active" : ""}">
          <div class="sb-row"><button type="button" class="sb-toggle" aria-expanded="${open}" aria-controls="${id}" aria-label="Show months in ${y.year}">${CHEVRON}</button><a href="${BLOG}archive/${y.year}/"${yCur}>${y.year}</a>${count(y.count)}</div>
          <ul class="sb-months" id="${id}"${open ? "" : " hidden"}>${months}</ul>
        </li>`;
    })
    .join("\n        ");
  return `<nav class="sb-section sb-archive" aria-label="Blog archive">
      <h2 class="sb-title">Blog archive</h2>
      <ul class="sb-periods">
        <li class="sb-row"><span class="sb-k">This week</span>${weekLink}${count(wk.count)}</li>
        <li class="sb-row"><span class="sb-k">This month</span>${monthLink}${count(mo.count)}</li>
      </ul>
      <ul class="sb-years">
        ${years}
      </ul>
    </nav>`;
}

function recentWeeksNav(ctx, activeWeek) {
  if (!ctx.recent.length) return "";
  return `<nav class="sb-section" aria-label="Recent weeks">
      <h2 class="sb-title">Recent weeks</h2>
      <ul>${ctx.recent
        .map((w) => {
          const on = w.start === activeWeek;
          return `<li class="sb-row${on ? " is-active" : ""}"><a href="${BLOG}archive/week/${w.start}/"${on ? ' aria-current="page"' : ""}>${esc(w.label)}</a>${count(w.count)}</li>`;
        })
        .join("")}</ul>
    </nav>`;
}

function relatedNav(post, posts) {
  const rel = relatedPosts(post, posts, 5, { ignoreWords: CONFIG.ignoreTitleWords || [] });
  const pages = relatedSitePages(post, CONFIG.relatedPages, 3);
  if (!rel.length && !pages.length) return "";
  return `<nav class="sb-section sb-related" aria-label="Related links">
      <h2 class="sb-title">Related links</h2>
      <ul>${[
        ...rel.map((r) => `<li><a href="${r.url}">${esc(r.title)}</a><time datetime="${r.published_at}">${esc(formatDayShort(r.published_at))}</time></li>`),
        ...pages.map((pg) => `<li class="sb-site"><a href="${esc(pg.url)}">${esc(pg.title)}</a></li>`),
      ].join("")}</ul>
    </nav>`;
}

function sidebar({ ctx, toc = [], post = null, posts = [], active = {}, activeWeek }) {
  const parts = [
    toc.length >= 2
      ? `<nav class="sb-section sb-toc toc-nav" aria-label="On this page">
      <h2 class="sb-title">On this page</h2>
      ${tocList(toc)}
    </nav>`
      : "",
    archiveTree(ctx, active),
    recentWeeksNav(ctx, activeWeek),
    `<div class="sb-section sb-full"><a class="sb-full-link" href="${BLOG}archive/">View full archive &rarr;</a></div>`,
    post ? relatedNav(post, posts) : "",
  ].filter(Boolean);
  return `<aside class="blog-sidebar" aria-label="Blog sidebar">
    ${parts.join("\n    ")}
  </aside>`;
}

// ── marker regions ──────────────────────────────────────────────────────────

function region(name) {
  return new RegExp(`<!-- blog:${name} -->[\\s\\S]*?<!-- /blog:${name} -->`);
}

function getRegion(html, name, where) {
  const m = html.match(new RegExp(`<!-- blog:${name} -->([\\s\\S]*?)<!-- /blog:${name} -->`));
  if (!m) throw new Error(`${where}: missing <!-- blog:${name} --> … <!-- /blog:${name} --> markers`);
  return m[1];
}

function setRegion(html, name, inner, where) {
  getRegion(html, name, where);
  return html.replace(region(name), () => `<!-- blog:${name} -->\n${inner}\n<!-- /blog:${name} -->`);
}

/** Old single-column post shape → two-column layout with markers. */
function migrateLayout(html, where) {
  if (html.includes("<!-- blog:body -->")) return html;
  const re = /<article class="section post">\s*<div class="wrap">([\s\S]*?)<\/div>\s*<\/article>/;
  if (!re.test(html)) throw new Error(`${where}: no <!-- blog:body --> markers and no <article class="section post"> to migrate`);
  return html.replace(
    re,
    (_, body) => `<div class="section post-section">
      <div class="wrap blog-layout">
        <article class="post">
<!-- blog:toc-mobile -->
<!-- /blog:toc-mobile -->
<!-- blog:body -->
${body.replace(/^\s*\n/, "").replace(/\s+$/, "")}
<!-- /blog:body -->
        </article>
<!-- blog:sidebar -->
<!-- /blog:sidebar -->
      </div>
    </div>`,
  );
}

function ensureAssets(html) {
  if (!html.includes('href="/assets/blog.css"')) {
    html = html.replace(
      /(<link rel="stylesheet" href="\/assets\/site\.css" \/>)/,
      `$1\n  <link rel="stylesheet" href="/assets/blog.css" />`,
    );
  }
  if (!html.includes('src="/assets/blog-sidebar.js"')) {
    html = html.replace(
      /(<script src="\/assets\/site\.js" defer><\/script>)/,
      `$1\n  <script src="/assets/blog-sidebar.js" defer></script>`,
    );
  }
  return html;
}

// ── pages ───────────────────────────────────────────────────────────────────

function renderPost(post, posts, ctx) {
  const where = path.basename(post.file);
  let html = ensureAssets(migrateLayout(post.html, where));
  const { html: body, toc } = slugifyHeadings(getRegion(html, "body", where));
  html = html.replace(region("body"), () => `<!-- blog:body -->${body}<!-- /blog:body -->`);
  const mobile =
    toc.length >= 2
      ? `<details class="toc-mobile">
  <summary>On this page</summary>
  <nav class="toc-nav" aria-label="On this page">${tocList(toc)}</nav>
</details>`
      : "";
  html = setRegion(html, "toc-mobile", mobile, where);
  const d = parseDate(post.published_at);
  html = setRegion(
    html,
    "sidebar",
    sidebar({ ctx, toc, post, posts, active: { year: d.getUTCFullYear(), month: d.getUTCMonth() + 1 } }),
    where,
  );
  return html;
}

function cardDate(p) {
  const d = parseDate(p.published_at);
  return `${d.getUTCDate()} ${MONTHS_SHORT[d.getUTCMonth()]} ${d.getUTCFullYear()}${p.category ? ` · ${esc(p.category.toUpperCase())}` : ""}`;
}

function renderIndex(indexHtml, posts) {
  const cards = posts
    .map(
      (p) => `          <article class="card reveal">
            <div class="card-top"><span class="card-index">${cardDate(p)}</span></div>
            <h3><a href="${p.url}">${esc(p.title)}</a></h3>
            <p>${p.excerpt}</p>
            <a class="arrow-link" href="${p.url}">Read the post</a>
          </article>`,
    )
    .join("\n");
  return setRegion(indexHtml, "cards", cards, "index.html");
}

/** Archive pages reuse index.html's head, header and footer so they never drift. */
function shell(indexHtml) {
  const start = indexHtml.indexOf('<main id="main">');
  const end = indexHtml.indexOf("</main>");
  if (start < 0 || end < 0) throw new Error('index.html: expected <main id="main"> … </main>');
  return { head: ensureAssets(indexHtml.slice(0, start)), tail: ensureAssets(indexHtml.slice(end + "</main>".length)) };
}

function setHeadMeta(head, { title, description, url }) {
  return head
    .replace(/<title>[\s\S]*?<\/title>/, () => `<title>${esc(title)}</title>`)
    .replace(/(<meta name="description" content=")[^"]*(")/, (_, a, b) => `${a}${esc(description)}${b}`)
    .replace(/(<link rel="canonical" href=")[^"]*(")/, (_, a, b) => `${a}${url}${b}`)
    .replace(/(<meta property="og:url" content=")[^"]*(")/, (_, a, b) => `${a}${url}${b}`)
    .replace(/(<meta property="og:title" content=")[^"]*(")/, (_, a, b) => `${a}${esc(title)}${b}`)
    .replace(/(<meta property="og:description" content=")[^"]*(")/, (_, a, b) => `${a}${esc(description)}${b}`);
}

function chip(href, label, on) {
  return `<a class="chip${on ? " is-active" : ""}" href="${href}"${on ? ' aria-current="page"' : ""}>${esc(label)}</a>`;
}

function filters(ctx, sel) {
  const rows = [
    `<div class="filter-row"><span class="filter-k">Year</span>${[
      chip(`${BLOG}archive/`, "All", !sel.year && !sel.week),
      ...ctx.tree.map((y) => chip(`${BLOG}archive/${y.year}/`, `${y.year} (${y.count})`, sel.year === y.year && !sel.month)),
    ].join("")}</div>`,
  ];
  const yr = sel.year && ctx.tree.find((y) => y.year === sel.year);
  if (yr) {
    rows.push(
      `<div class="filter-row"><span class="filter-k">Month</span>${yr.months
        .map((m) => chip(`${BLOG}archive/${yr.year}/${m.mm}/`, `${monthName(m.month)} (${m.count})`, sel.month === m.month))
        .join("")}</div>`,
    );
  }
  if (ctx.recent.length) {
    rows.push(
      `<div class="filter-row"><span class="filter-k">Week</span>${ctx.recent
        .map((w) => chip(`${BLOG}archive/week/${w.start}/`, `${w.label} (${w.count})`, sel.week === w.start))
        .join("")}</div>`,
    );
  }
  return `<nav class="archive-filters" aria-label="Filter archive">
            ${rows.join("\n            ")}
          </nav>`;
}

function postList(list) {
  return `<ol class="archive-list">
${list
  .map(
    (p) => `            <li class="archive-item">
              <a class="archive-title" href="${p.url}">${esc(p.title)}</a>
              <div class="archive-meta"><time datetime="${p.published_at}">${esc(formatLong(p.published_at))}</time>${[
                ...p.categories,
                ...p.tags,
              ]
                .map((t) => `<span class="chip chip-static">${esc(t)}</span>`)
                .join("")}</div>
            </li>`,
  )
  .join("\n")}
          </ol>`;
}

function listingPages(shellParts, { rel, heading, lede, list, ctx, sel, active, activeWeek }) {
  const out = [];
  const pages = Math.max(1, Math.ceil(list.length / PAGE_SIZE));
  for (let n = 1; n <= pages; n++) {
    const dir = n === 1 ? rel : `${rel}page/${n}/`;
    const url = `${BLOG}${dir}`;
    const pager =
      pages > 1
        ? `<nav class="pager" aria-label="Pagination">
            ${n > 1 ? `<a rel="prev" href="${BLOG}${n === 2 ? rel : `${rel}page/${n - 1}/`}">&larr; Newer</a>` : "<span></span>"}
            <span>Page ${n} of ${pages}</span>
            ${n < pages ? `<a rel="next" href="${BLOG}${rel}page/${n + 1}/">Older &rarr;</a>` : "<span></span>"}
          </nav>`
        : "";
    const title = `${heading}${n > 1 ? ` (page ${n})` : ""} — NebulaDB blog archive`;
    const head = setHeadMeta(shellParts.head, { title, description: `${heading}: ${lede}`, url: `${SITE_URL}${url}` });
    const html = `${head}<main id="main">
    <section class="hero" style="padding-bottom:1.5rem">
      <div class="wrap">
        <p class="eyebrow">Blog archive</p>
        <h1>${esc(heading)}</h1>
        <p class="lead">${esc(lede)}</p>
      </div>
    </section>

    <div class="section post-section">
      <div class="wrap blog-layout">
        <div class="archive">
          ${filters(ctx, sel)}
          ${postList(list.slice((n - 1) * PAGE_SIZE, n * PAGE_SIZE))}
          ${pager}
        </div>
${sidebar({ ctx, active: { ...active, page: true }, activeWeek })}
      </div>
    </div>
  </main>${shellParts.tail}`;
    out.push({ file: path.join(BLOG_DIR, dir, "index.html"), html, url });
  }
  return out;
}

function archivePages(shellParts, posts, ctx) {
  const pages = [];
  pages.push(
    ...listingPages(shellParts, { rel: "archive/", heading: "Full archive", lede: `All ${plural(posts.length)}, newest first.`, list: posts, ctx, sel: {}, active: {} }),
  );
  for (const y of ctx.tree) {
    pages.push(
      ...listingPages(shellParts, { rel: `archive/${y.year}/`, heading: `${y.year}`, lede: `${plural(y.count)} published in ${y.year}.`, list: y.posts, ctx, sel: { year: y.year }, active: { year: y.year } }),
    );
    for (const m of y.months) {
      const label = `${monthName(m.month)} ${y.year}`;
      pages.push(
        ...listingPages(shellParts, {
          rel: `archive/${y.year}/${m.mm}/`,
          heading: label,
          lede: `${plural(m.count)} published in ${label}.`,
          list: m.posts,
          ctx,
          sel: { year: y.year, month: m.month },
          active: { year: y.year, month: m.month },
        }),
      );
    }
  }
  for (const w of ctx.allWeeks) {
    pages.push(
      ...listingPages(shellParts, {
        rel: `archive/week/${w.start}/`,
        heading: w.label,
        lede: `${plural(w.count)} published in the week starting Monday ${formatDayShort(w.start)}.`,
        list: w.posts,
        ctx,
        sel: { week: w.start },
        active: {},
        activeWeek: w.start,
      }),
    );
  }
  return pages;
}

function renderSitemap(xml, urls) {
  const blogLoc = `${SITE_URL}${BLOG}`;
  const kept = xml
    .split("\n")
    .filter((l) => !(l.includes("<loc>") && l.includes(blogLoc)));
  const end = kept.findIndex((l) => l.includes("</urlset>"));
  const entries = urls.map((u) => `  <url><loc>${SITE_URL}${u}</loc></url>`);
  return [...kept.slice(0, end), ...entries, ...kept.slice(end)].join("\n");
}

function listFiles(dir) {
  if (!fs.existsSync(dir)) return [];
  return fs.readdirSync(dir, { recursive: true }).map((f) => path.join(dir, String(f))).filter((f) => fs.statSync(f).isFile());
}

// ── main ────────────────────────────────────────────────────────────────────

function main() {
  const posts = loadPosts();
  if (posts.some((p) => p.slug === "archive" || p.slug === "posts")) throw new Error('a post slug collides with "archive" or "posts"');
  const now = parseDate(process.env.BLOG_BUILD_DATE) || new Date();
  const ctx = {
    tree: buildArchiveTree(posts),
    periods: currentPeriods(posts, now),
    recent: recentWeeks(posts, 4),
    allWeeks: weeksWithPosts(posts),
  };

  const outputs = new Map(); // abs path → content
  for (const p of posts) outputs.set(p.file, renderPost(p, posts, ctx));

  const indexFile = path.join(BLOG_DIR, "index.html");
  const indexHtml = renderIndex(fs.readFileSync(indexFile, "utf8"), posts);
  outputs.set(indexFile, indexHtml);

  const archive = archivePages(shell(indexHtml), posts, ctx);
  for (const a of archive) outputs.set(a.file, a.html);

  const index = posts.map(({ slug, url, title, published_at, category, tags, excerpt }) => ({
    slug,
    url,
    title,
    date: published_at,
    category,
    tags,
    excerpt,
  }));
  outputs.set(path.join(BLOG_DIR, "posts.json"), `${JSON.stringify({ posts: index }, null, 2)}\n`);

  const sitemapFile = path.join(SITE_DIR, "sitemap.xml");
  if (fs.existsSync(sitemapFile)) {
    outputs.set(
      sitemapFile,
      renderSitemap(fs.readFileSync(sitemapFile, "utf8"), [BLOG, ...posts.map((p) => p.url), ...archive.map((a) => a.url)]),
    );
  }

  const archiveDir = path.join(BLOG_DIR, "archive");
  const stale = listFiles(archiveDir).filter((f) => !outputs.has(f));
  const changed = [...outputs].filter(([f, c]) => !fs.existsSync(f) || fs.readFileSync(f, "utf8") !== c).map(([f]) => f);

  const rel = (f) => path.relative(SITE_DIR, f);
  if (CHECK) {
    if (changed.length || stale.length) {
      console.error("Blog output is stale — run: node website/blog/build-blog.mjs");
      for (const f of changed) console.error(`  changed: ${rel(f)}`);
      for (const f of stale) console.error(`  stale:   ${rel(f)}`);
      process.exit(1);
    }
    console.log(`Blog up to date (${posts.length} posts, ${archive.length} archive pages).`);
    return;
  }
  for (const f of stale) fs.rmSync(f);
  for (const f of changed) {
    fs.mkdirSync(path.dirname(f), { recursive: true });
    fs.writeFileSync(f, outputs.get(f));
  }
  // prune now-empty archive directories
  if (fs.existsSync(archiveDir)) {
    const dirs = fs.readdirSync(archiveDir, { recursive: true }).map((d) => path.join(archiveDir, String(d)))
      .filter((d) => fs.statSync(d).isDirectory()).sort((a, b) => b.length - a.length);
    for (const d of dirs) if (!fs.readdirSync(d).length) fs.rmdirSync(d);
  }
  console.log(`Built ${posts.length} posts, ${archive.length} archive pages; ${changed.length} file(s) written, ${stale.length} removed.`);
}

main();
