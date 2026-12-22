#!/usr/bin/env node
/**
 * Record the showcase video library (#/videos).
 *
 *   # NebulaDB API (e.g. int, port-forwarded) + the showcase dev server:
 *   kubectl -n int port-forward svc/nebuladb 18081:8080 &
 *   NEBULA_TARGET=http://127.0.0.1:18081 npx vite --port 5173 &
 *
 *   PLAYWRIGHT_DIR=/path/with/node_modules node tours/record-videos.mjs [--dry] [--list] [slug|topic ...]
 *
 * Video definitions live in tours/videos/*.mjs (default export: an array).
 * With no names, every video is recorded. Outputs are described in
 * tours/lib/recorder.mjs. Needs macOS `say`, ffmpeg/ffprobe and Playwright.
 */
import { readdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { record } from "./lib/recorder.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const dir = path.join(here, "videos");
const all = [];
for (const f of readdirSync(dir).filter((f) => f.endsWith(".mjs")).sort()) {
  const mod = await import(pathToFileURL(path.join(dir, f)).href);
  for (const v of mod.default) all.push({ ...v, _file: f });
}
const seen = new Set();
for (const v of all) {
  if (seen.has(v.slug)) throw new Error(`duplicate slug '${v.slug}' (${v._file})`);
  seen.add(v.slug);
}

const args = process.argv.slice(2);
const dry = args.includes("--dry");
if (args.includes("--list")) {
  for (const v of all) console.log(`${v.slug.padEnd(34)} ${v.topic.padEnd(22)} ${v._file}`);
  process.exit(0);
}
const names = args.filter((a) => !a.startsWith("--"));
const pick = names.length
  ? all.filter((v) => names.includes(v.slug) || names.includes(v.topic) || names.includes(v._file.replace(/\.mjs$/, "")))
  : all;
if (names.length && pick.length === 0) throw new Error(`nothing matches ${names.join(", ")} (try --list)`);

const failed = [];
for (const v of pick) {
  try {
    await record(v, { dry });
  } catch (e) {
    failed.push(v.slug);
    console.error(`✗ ${v.slug}: ${e.message}`);
  }
}
if (failed.length) {
  console.error(`failed: ${failed.join(" ")}`);
  process.exit(1);
}
