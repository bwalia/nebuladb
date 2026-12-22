import { test } from "node:test";
import assert from "node:assert/strict";
import {
  archiveHref,
  assignHeadingIds,
  buildArchiveTree,
  currentPeriods,
  filterArchive,
  isoDay,
  parseBlogHash,
  recentWeeks,
  relatedPosts,
  weekStart,
} from "./blogArchive.ts";

const posts = [
  { slug: "a", title: "Kubeflow and Argo CD MLOps", date: "2025-07-21", tags: ["MLOps"] },
  { slug: "b", title: "Resolve Kubernetes incidents", date: "2026-10-13", tags: ["SRE"] },
  { slug: "c", title: "Kubernetes on iOS", date: "2026-11-04", tags: ["SRE", "iOS"] },
  { slug: "d", title: "Another October post", date: "2026-10-14" },
];

test("weekStart is the Monday (UTC) of the week", () => {
  assert.equal(isoDay(weekStart("2026-12-14")!), "2026-12-14"); // Monday
  assert.equal(isoDay(weekStart("2026-12-20")!), "2026-12-14"); // Sunday
  assert.equal(isoDay(weekStart("2026-11-04")!), "2026-11-02"); // Wednesday
  assert.equal(isoDay(weekStart("2026-01-01")!), "2025-12-29"); // crosses the year
});

test("buildArchiveTree: years and months desc with counts", () => {
  const tree = buildArchiveTree(posts);
  assert.deepEqual(tree.map((y) => [y.year, y.count]), [[2026, 3], [2025, 1]]);
  assert.deepEqual(tree[0].months.map((m) => [m.mm, m.count]), [["11", 1], ["10", 2]]);
  assert.deepEqual(tree[0].months[1].posts.map((p) => p.slug), ["d", "b"]);
});

test("recentWeeks: only weeks with posts, newest first, day-month-year labels", () => {
  const w = recentWeeks(posts, 4);
  assert.deepEqual(w.map((x) => [x.start, x.count]), [["2026-11-02", 1], ["2026-10-12", 2], ["2025-07-21", 1]]);
  assert.equal(w[0].label, "Week of 2 Nov 2026");
  assert.equal(recentWeeks(posts, 2).length, 2);
});

test("currentPeriods counts this week and this month", () => {
  const p = currentPeriods(posts, new Date("2026-10-15T12:00:00Z"));
  assert.equal(p.week.label, "Week of 12 Oct 2026");
  assert.equal(p.week.count, 2);
  assert.equal(p.month.label, "October 2026");
  assert.equal(p.month.count, 2);
});

test("relatedPosts: tags 3, title words 1, drops zero, excludes self, ignores brand", () => {
  assert.deepEqual(relatedPosts(posts[1], posts).map((p) => p.slug), ["c"]);
  assert.deepEqual(relatedPosts(posts[3], posts), []);
  const brand = [
    { slug: "x", title: "NebulaDB follower PVC", date: "2026-11-19" },
    { slug: "y", title: "NebulaDB memory", date: "2026-10-31" },
  ];
  assert.deepEqual(relatedPosts(brand[0], brand).map((p) => p.slug), ["y"]);
  assert.deepEqual(relatedPosts(brand[0], brand, 5, { ignoreWords: ["nebuladb"] }), []);
  // a title word found in the other post's summary counts as a keyword match
  const sum = [
    { slug: "p", title: "Live leader resize", date: "2026-10-13", summary: "" },
    { slug: "q", title: "Tech note", date: "2026-10-13", summary: "An in-place resize of the leader" },
  ];
  assert.deepEqual(relatedPosts(sum[0], sum).map((p) => p.slug), ["q"]);
});

test("assignHeadingIds: slugs, de-dup with -2, keeps existing ids, H2/H3 only", () => {
  const toc = assignHeadingIds([
    { level: 2, text: "What's new" },
    { level: 3, text: "  1. Who   provides what " },
    { level: 2, text: "What's new" },
    { level: 2, text: "Kept", id: "keep" },
    { level: 2, text: "keep" },
    { level: 4, text: "skip" },
  ]);
  assert.deepEqual(toc.map((t) => [t.level, t.id]), [[2, "whats-new"], [3, "1-who-provides-what"], [2, "whats-new-2"], [2, "keep"], [2, "keep-2"]]);
  assert.equal(toc[1].text, "1. Who provides what");
});

test("parseBlogHash and archiveHref round-trip", () => {
  const slugs = ["a", "b"];
  assert.deepEqual(parseBlogHash("#/blog", slugs), { kind: "list" });
  assert.deepEqual(parseBlogHash("#/blog/nope", slugs), { kind: "list" });
  assert.deepEqual(parseBlogHash("#/blog/a", slugs), { kind: "post", slug: "a", section: null });
  assert.deepEqual(parseBlogHash("#/blog/a#tldr", slugs), { kind: "post", slug: "a", section: "tldr" });
  assert.deepEqual(parseBlogHash(archiveHref(), slugs), { kind: "archive", year: undefined, month: undefined, page: 1 });
  assert.deepEqual(parseBlogHash(archiveHref({ year: 2026, month: 3 }), slugs), { kind: "archive", year: 2026, month: 3, page: 1 });
  assert.equal(archiveHref({ year: 2026, month: 3 }), "#/blog/archive/2026/03");
  assert.deepEqual(parseBlogHash(archiveHref({ week: "2026-10-12", page: 2 }), slugs), { kind: "archive", week: "2026-10-12", page: 2 });
});

test("filterArchive selects by year, month and week", () => {
  assert.deepEqual(filterArchive(posts, {}).map((p) => p.slug), ["c", "d", "b", "a"]);
  assert.deepEqual(filterArchive(posts, { year: 2026, month: 10 }).map((p) => p.slug), ["d", "b"]);
  assert.deepEqual(filterArchive(posts, { week: "2026-10-12" }).map((p) => p.slug), ["d", "b"]);
  assert.deepEqual(filterArchive(posts, { year: 2025 }).map((p) => p.slug), ["a"]);
});
