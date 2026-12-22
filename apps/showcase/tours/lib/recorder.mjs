/**
 * Shared recorder for the showcase video library (#/videos).
 *
 * A video is a plain object (see tours/videos/*.mjs):
 *
 *   {
 *     slug, title, topic, tags: [...], summary,      // library metadata
 *     tab: "semcache" | hash: "#/labs?pack=…",       // what to open
 *     kicker,                                        // small line on the title card
 *     intro: "narration over the title card",
 *     setup: async (h) => {},                        // optional, before narration
 *     segments: [{ chapter?, say, cap?, act? }],     // chapter = starts a new chapter
 *     end: { say, title, sub, stats: [[value, label], …] },
 *   }
 *
 * For each video it drives the showcase with Playwright, narrates every
 * segment with macOS `say` (en-GB), overlays captions and title cards, and
 * muxes with ffmpeg. Outputs:
 *   public/videos/<slug>.mp4
 *   public/videos/posters/<slug>.jpg
 *   public/videos/captions/<slug>.vtt
 *   src/videos/generated/<slug>.json   (metadata, chapters, transcript, duration)
 */
import { execFileSync } from "node:child_process";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(here, "../..");
const OUT = path.join(ROOT, "public/videos");
const META = path.join(ROOT, "src/videos/generated");
const WORK = process.env.TOUR_WORK || path.join(ROOT, ".tour-work");
const BASE = process.env.SHOWCASE_URL || "http://localhost:5173";
const VOICE = process.env.TOUR_VOICE || "Daniel";
const RATE = process.env.TOUR_RATE || "178";
const W = 1440;
const H = 900;

const req = createRequire(path.join(process.env.PLAYWRIGHT_DIR || here, "noop.js"));
// Loaded on first recording, so --list and --dry work without Playwright.
const chromium = () => req("playwright").chromium;

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/* ------------------------------ overlay ------------------------------ */
const OVERLAY = `
(() => {
  const css = \`
  #tour-cap{position:fixed;left:50%;bottom:28px;transform:translateX(-50%);max-width:1100px;z-index:99999;
    background:rgba(8,10,14,.92);color:#fff;border:1px solid rgba(76,141,255,.55);border-radius:14px;padding:12px 20px;
    font:500 19px/1.4 Poppins,Helvetica,Arial,sans-serif;box-shadow:0 10px 40px rgba(0,0,0,.5);transition:opacity .3s;opacity:0;pointer-events:none}
  #tour-cap b{color:#3FB950;font-weight:600}
  #tour-card{position:fixed;inset:0;z-index:100000;display:flex;align-items:center;justify-content:center;
    background:radial-gradient(1200px 600px at 30% 20%,#13233f,#05070b);color:#EDEDEE;transition:opacity .5s;opacity:0;pointer-events:none}
  #tour-card .k{font:600 14px/1 "JetBrains Mono",monospace;letter-spacing:.25em;color:#4C8DFF;text-transform:uppercase}
  #tour-card h1{font:700 56px/1.1 Unbounded,Poppins,sans-serif;margin:18px 0 14px}
  #tour-card p{font:400 22px/1.5 Poppins,sans-serif;color:#b9bcc4;max-width:900px;margin:0 auto}
  #tour-card .stat{display:inline-block;margin:28px 14px 0;padding:14px 22px;border:1px solid #2a3a55;border-radius:14px;background:rgba(63,185,80,.08)}
  #tour-card .stat div:first-child{font:700 34px/1.1 Unbounded,sans-serif;color:#3FB950}
  #tour-card .stat div:last-child{font:400 15px/1.3 Poppins,sans-serif;color:#9aa0aa;margin-top:6px}
  #tour-card .brand{margin-top:34px;font:600 15px/1 "JetBrains Mono",monospace;letter-spacing:.2em;color:#6b7380}
  .tour-hl{outline:3px solid #4C8DFF !important;outline-offset:4px;border-radius:10px;transition:outline-color .3s}\`;
  const boot = () => {
    if (document.getElementById("tour-cap")) return;
    const s = document.createElement("style"); s.textContent = css; document.head.appendChild(s);
    const c = document.createElement("div"); c.id = "tour-cap"; document.body.appendChild(c);
    const k = document.createElement("div"); k.id = "tour-card"; document.body.appendChild(k);
  };
  window.__tour = {
    cap(html){ boot(); const c=document.getElementById("tour-cap"); if(!html){c.style.opacity=0;return;} c.innerHTML=html; c.style.opacity=1; },
    card(html){ boot(); const k=document.getElementById("tour-card"); if(!html){k.style.opacity=0;return;} k.innerHTML='<div style="text-align:center;padding:40px">'+html+'</div>'; k.style.opacity=1; },
    hl(sel){ document.querySelectorAll(".tour-hl").forEach(e=>e.classList.remove("tour-hl")); if(!sel) return; const e=document.querySelector(sel); if(e){ e.classList.add("tour-hl"); } },
  };
  if (document.readyState !== "loading") boot(); else document.addEventListener("DOMContentLoaded", boot);
})();`;

export function card({ kicker, title, sub, stats = [] }) {
  return (
    `<div class="k">${kicker ?? ""}</div><h1>${title}</h1><p>${sub ?? ""}</p>` +
    stats.map(([v, l]) => `<div class="stat"><div>${v}</div><div>${l}</div></div>`).join("") +
    `<div class="brand">NEBULADB</div>`
  );
}

/* ------------------------------ helpers ------------------------------ */
/**
 * Helpers handed to every `act` / `setup`. Selectors are Playwright
 * selectors scoped to <main> where noted, so the sidebar never matches.
 */
export function makeHelpers(page) {
  const main = page.locator("main");
  const center = async (loc, block = "center") => {
    await loc.evaluate((e, b) => e.scrollIntoView({ behavior: "smooth", block: b }), block);
    await sleep(650);
  };
  const moveTo = async (loc) => {
    const box = await loc.boundingBox();
    if (box) await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2, { steps: 12 });
    await sleep(200);
  };
  const h = {
    page,
    main,
    sleep,
    cap: (html) => page.evaluate((x) => window.__tour.cap(x), html),
    card: (html) => page.evaluate((x) => window.__tour.card(x), html),
    /** Outline a CSS selector (null clears). */
    hl: (sel) => page.evaluate((s) => window.__tour.hl(s), sel),
    /** Outline the first element in <main> containing `text` (null clears). */
    hlText: async (text, tag = "*") => {
      await page.evaluate(() => document.querySelectorAll(".tour-hl").forEach((e) => e.classList.remove("tour-hl")));
      if (!text) return;
      const loc = main.locator(tag, { hasText: text }).last();
      await center(loc);
      await loc.evaluate((e) => e.classList.add("tour-hl"));
    },
    scrollTo: async (sel, block = "center") => center(page.locator(sel).first(), block),
    scrollToText: async (text, block = "center") => center(main.getByText(text, { exact: false }).first(), block),
    click: async (sel) => {
      const loc = page.locator(sel).first();
      await center(loc);
      await moveTo(loc);
      await loc.click();
    },
    /** Click the first enabled button in <main> whose text contains `text` (string or RegExp). */
    clickBtn: async (text, { timeout = 90000 } = {}) => {
      const b = main.locator("button", { hasText: text }).first();
      await b.waitFor({ state: "visible", timeout });
      await center(b);
      await moveTo(b);
      await page.waitForFunction((el) => !el.disabled, await b.elementHandle(), { timeout });
      await b.click();
    },
    /** Type into an input/textarea (Playwright selector), clearing it first. */
    type: async (sel, text, delay = 30) => {
      const loc = page.locator(sel).first();
      await center(loc);
      await moveTo(loc);
      await loc.click();
      await loc.fill("");
      await loc.pressSequentially(text, { delay });
    },
    /** Wait until `text` appears anywhere in <main>. */
    waitText: (text, timeout = 90000) => main.getByText(text, { exact: false }).first().waitFor({ state: "visible", timeout }),
    /** Wait until no "…ing…" spinner/disabled busy button remains in <main>. */
    waitIdle: async (timeout = 120000) => {
      await sleep(400);
      await page.waitForFunction(
        () => {
          const m = document.querySelector("main");
          if (!m) return true;
          const t = m.innerText;
          return !/(searching|thinking|running|seeding|loading|generating|streaming)…/i.test(t);
        },
        null,
        { timeout }
      );
    },
    scrollBy: async (px) => {
      await page.evaluate((y) => document.querySelector("main")?.scrollBy({ top: y, behavior: "smooth" }), px);
      await sleep(900);
    },
    top: async () => {
      await page.evaluate(() => document.querySelector("main")?.scrollTo({ top: 0, behavior: "smooth" }));
      await sleep(700);
    },
  };
  return h;
}

/* ------------------------------ recorder ------------------------------ */
function tts(text, file) {
  execFileSync("say", ["-v", VOICE, "-r", RATE, "-o", file, text]);
  const d = execFileSync("ffprobe", ["-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", file]).toString();
  return Math.round(Number(d) * 1000);
}

const vttTime = (ms) => {
  const t = Math.max(0, Math.round(ms));
  const h = String(Math.floor(t / 3600000)).padStart(2, "0");
  const m = String(Math.floor((t % 3600000) / 60000)).padStart(2, "0");
  const s = String(Math.floor((t % 60000) / 1000)).padStart(2, "0");
  return `${h}:${m}:${s}.${String(t % 1000).padStart(3, "0")}`;
};

/** Split narration into caption cues of at most ~2 lines each. */
function cues(text, startMs, durMs) {
  const sentences = text.match(/[^.!?]+[.!?]*\s*/g) ?? [text];
  const chunks = [];
  for (const s of sentences) {
    const words = s.trim().split(/\s+/);
    for (let i = 0; i < words.length; i += 16) chunks.push(words.slice(i, i + 16).join(" "));
  }
  const total = chunks.reduce((n, c) => n + c.length, 0) || 1;
  let t = startMs;
  return chunks.map((c) => {
    const d = (durMs * c.length) / total;
    const cue = { from: t, to: t + d, text: c };
    t += d;
    return cue;
  });
}

function validate(v) {
  for (const k of ["slug", "title", "topic", "summary", "intro", "segments", "end"]) {
    if (!v[k]) throw new Error(`video ${v.slug ?? "?"}: missing '${k}'`);
  }
  if (!v.tab && !v.hash) throw new Error(`video ${v.slug}: needs 'tab' or 'hash'`);
  if (!/^[a-z0-9-]+$/.test(v.slug)) throw new Error(`video ${v.slug}: slug must be kebab-case`);
}

/* ------------------------------ machine-wide slots ------------------------------ */
// Screen recording is timing-sensitive: under heavy CPU load Chromium drops
// frames and actions time out. So at most TOUR_MAX_PARALLEL recordings run on
// this machine at once (others wait), and one slug is never recorded twice
// at the same time.
const SLOTS = process.env.TOUR_SLOTS_DIR || path.join(os.tmpdir(), "nebula-tour-slots");
const MAX_PARALLEL = Math.max(1, Number(process.env.TOUR_MAX_PARALLEL) || 2);

const alive = (pid) => {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
};

/** mkdir-based lock; a lock whose owner process is gone is taken over. */
function tryLock(dir) {
  try {
    mkdirSync(dir);
  } catch {
    let pid = 0;
    try {
      pid = Number(readFileSync(path.join(dir, "pid"), "utf8"));
    } catch {}
    if (pid && alive(pid)) return false;
    rmSync(dir, { recursive: true, force: true });
    try {
      mkdirSync(dir);
    } catch {
      return false;
    }
  }
  writeFileSync(path.join(dir, "pid"), String(process.pid));
  return true;
}

async function acquire(slug) {
  mkdirSync(SLOTS, { recursive: true });
  const own = path.join(SLOTS, `slug-${slug}`);
  if (!tryLock(own)) throw new Error(`'${slug}' is already being recorded by another process`);
  let waited = false;
  for (;;) {
    for (let i = 0; i < MAX_PARALLEL; i++) {
      const slot = path.join(SLOTS, `slot-${i}`);
      if (tryLock(slot)) {
        return () => {
          rmSync(slot, { recursive: true, force: true });
          rmSync(own, { recursive: true, force: true });
        };
      }
    }
    if (!waited) {
      console.log(`  ${slug}: waiting for a recording slot (max ${MAX_PARALLEL} at once on this machine)…`);
      waited = true;
    }
    await sleep(3000);
  }
}

export async function record(v, opts = {}) {
  validate(v);
  if (opts.dry) return recordNow(v, opts);
  const release = await acquire(v.slug);
  try {
    return await recordNow(v, opts);
  } finally {
    release();
  }
}

async function recordNow(v, { dry = false } = {}) {
  const dir = path.join(WORK, v.slug);
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });

  // Segment 0 is the title card; the last is the end card.
  const plan = [
    { chapter: "Introduction", say: v.intro, card: card({ kicker: v.kicker ?? v.topic, title: v.title, sub: v.cardSub ?? v.summary }) },
    ...v.segments.map((s, i) => ({ ...s, chapter: s.chapter ?? (i === 0 ? "The demo" : undefined) })),
    { chapter: "Recap", say: v.end.say, card: card({ kicker: "Recap", title: v.end.title, sub: v.end.sub, stats: v.end.stats ?? [] }) },
  ].map((s, i) => {
    const f = path.join(dir, `seg${i}.aiff`);
    return { ...s, audio: f, ms: tts(s.say, f) };
  });
  const est = plan.reduce((n, s) => n + s.ms + 450, 0);
  if (dry) {
    console.log(`${v.slug}: ${plan.length} segments, ~${(est / 1000).toFixed(0)} s narration`);
    return null;
  }

  const browser = await chromium().launch({ executablePath: process.env.CHROME || undefined });
  const ctx = await browser.newContext({
    viewport: { width: W, height: H },
    colorScheme: "dark",
    recordVideo: { dir, size: { width: W, height: H } },
  });
  await ctx.addInitScript(OVERLAY);
  // Keep recordings out of the showcase's own visitor analytics.
  await ctx.addInitScript(() => {
    try {
      localStorage.setItem("nebula-theme", "dark");
      sessionStorage.setItem("nebula-recording", "1");
    } catch {}
  });
  const page = await ctx.newPage();
  const t0 = Date.now();
  await page.goto(`${BASE}/${v.hash ?? `#/tab/${v.tab}`}`);
  await page.waitForSelector("main", { timeout: 60000 });
  const h = makeHelpers(page);
  // Cover the page while it loads and seeds; the intro card replaces this.
  await h.card('<div style="height:10px"></div>');
  if (v.setup) await v.setup(h);

  const starts = [];
  const warnings = [];
  for (const [i, s] of plan.entries()) {
    starts.push(Date.now() - t0);
    if (s.card) await h.card(s.card);
    else if (i === 1) await h.card(null);
    await h.cap(s.cap ?? null);
    const act = s.act ? s.act(h) : Promise.resolve();
    await Promise.all([
      act.catch((e) => {
        const msg = `${v.slug} seg ${i}: ${e.message.split("\n")[0]}`;
        warnings.push(msg);
        console.warn(`  warning: ${msg}`);
      }),
      sleep(s.ms + 450),
    ]);
    if (i === plan.length - 2) await h.cap(null);
  }
  await sleep(1400);
  const total = Date.now() - t0;
  await page.screenshot({ path: path.join(dir, "last.png") });
  await page.close();
  const raw = await page.video().path();
  await ctx.close();
  await browser.close();

  // Trim the page-load/setup lead-in: the video starts at the title card.
  const trim = Math.max(0, starts[0] - 200);
  const rel = starts.map((s) => s - trim);
  const durMs = total - trim;
  mkdirSync(OUT, { recursive: true });
  const out = path.join(OUT, `${v.slug}.mp4`);
  const args = ["-y", "-ss", (trim / 1000).toFixed(3), "-i", raw];
  plan.forEach((s) => args.push("-i", s.audio));
  const mix = plan.map((_, i) => `[${i + 1}:a]adelay=${rel[i]}|${rel[i]}[a${i}]`).join(";");
  const filter = `${mix};${plan.map((_, i) => `[a${i}]`).join("")}amix=inputs=${plan.length}:normalize=0,volume=1.6[aout];[0:v]scale=1280:-2,fps=25[vout]`;
  args.push(
    "-filter_complex", filter, "-map", "[vout]", "-map", "[aout]",
    "-t", (durMs / 1000).toFixed(3),
    "-c:v", "libx264", "-preset", "slow", "-crf", "27", "-pix_fmt", "yuv420p",
    "-c:a", "aac", "-b:a", "96k", "-movflags", "+faststart", out
  );
  execFileSync("ffmpeg", args, { stdio: ["ignore", "ignore", "pipe"] });

  // Poster: a live-demo frame from the middle of the first demo segment onwards.
  mkdirSync(path.join(OUT, "posters"), { recursive: true });
  const posterAt = v.posterAt ?? (rel[Math.min(2, plan.length - 2)] + 1500) / 1000;
  execFileSync("ffmpeg", [
    "-y", "-v", "error", "-ss", posterAt.toFixed(1), "-i", out,
    "-frames:v", "1", "-vf", "scale=960:-2", "-q:v", "4", path.join(OUT, "posters", `${v.slug}.jpg`),
  ]);

  // Captions (WebVTT) from the narration.
  mkdirSync(path.join(OUT, "captions"), { recursive: true });
  const vtt = ["WEBVTT", ""];
  plan.forEach((s, i) => {
    for (const c of cues(s.say, rel[i], s.ms)) vtt.push(`${vttTime(c.from)} --> ${vttTime(c.to)}`, c.text, "");
  });
  writeFileSync(path.join(OUT, "captions", `${v.slug}.vtt`), vtt.join("\n"));

  // Library metadata.
  const chapters = [];
  plan.forEach((s, i) => {
    if (s.chapter) chapters.push({ t: Math.round(rel[i] / 1000), title: s.chapter });
  });
  mkdirSync(META, { recursive: true });
  const meta = {
    slug: v.slug,
    title: v.title,
    topic: v.topic,
    tags: v.tags ?? [],
    summary: v.summary,
    // linkHash: where the library's "Try this demo live" goes when it differs
    // from the page the recording opens (e.g. the /cockpit route).
    tab: v.linkHash ? null : v.tab ?? null,
    hash: v.linkHash ?? v.hash ?? null,
    level: v.level ?? "Demo",
    duration: Math.round(durMs / 1000),
    src: `/videos/${v.slug}.mp4`,
    poster: `/videos/posters/${v.slug}.jpg`,
    captions: `/videos/captions/${v.slug}.vtt`,
    chapters,
    transcript: plan.map((s) => s.say).join("\n\n"),
    recordedAt: new Date().toISOString().slice(0, 10),
  };
  writeFileSync(path.join(META, `${v.slug}.json`), JSON.stringify(meta, null, 2) + "\n");
  if (!process.env.TOUR_KEEP) rmSync(dir, { recursive: true, force: true });
  console.log(`✓ ${v.slug}: ${(durMs / 1000).toFixed(1)} s, ${chapters.length} chapters${warnings.length ? `, ${warnings.length} warning(s)` : ""}`);
  return { out, meta, warnings };
}
