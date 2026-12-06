// Cluster & ops: topology, rebalance primitives, admin/EXPLAIN, Mission Control.
//
// SAFETY: these tabs sit on the shared int cluster. Nothing here clicks a
// control that changes it (promote, import, home-region seed, empty bucket,
// snapshot, WAL compact). As a second guard, every video blocks any
// non-GET request to /api/v1/admin/* and /peer/* at the browser level.
//
// Cockpit peer probes: the Vite dev server does not proxy /peer/* (nginx does
// in prod), so the cockpit would show the follower and region-b as
// "unreachable". The cockpit video routes GET /peer/<id>/healthz to the real
// int peers through port-forwards, exactly as nginx does in prod:
//   KUBECONFIG=… kubectl -n int port-forward svc/nebuladb-follower 18096:8080 &
//   KUBECONFIG=… kubectl -n int port-forward svc/nebuladb-region-b 18097:8080 &
// (override with COCKPIT_FOLLOWER_URL / COCKPIT_REGION_B_URL).

const guard = async (h) => {
  await h.page.route(/\/(peer|api\/v1\/admin)\//, (r) =>
    r.request().method() === "GET" ? r.continue() : r.abort()
  );
};

/** Scroll a Playwright locator into view and outline it. */
const hlLoc = async (h, loc, block = "center") => {
  await h.page.evaluate(() => document.querySelectorAll(".tour-hl").forEach((e) => e.classList.remove("tour-hl")));
  await loc.evaluate((e, b) => e.scrollIntoView({ behavior: "smooth", block: b }), block);
  await h.sleep(650);
  await loc.evaluate((e) => e.classList.add("tour-hl"));
};

const section = (h, title) => h.main.locator("section", { has: h.page.locator("h3", { hasText: title }) }).first();

const openUnderTheHood = async (h) => {
  const b = h.main.locator("button", { hasText: "Show me what's happening" }).first();
  if ((await b.getAttribute("aria-expanded")) !== "true") await b.click();
  await h.sleep(500);
  // Outline the whole panel: its rows re-render on every poll.
  await hlLoc(h, b.locator(".."), "end");
};

/* ------------------------------ cockpit helpers ------------------------------ */
const ck = (h, sel) => h.page.locator(`.nebula-cockpit ${sel}`).first();
const ckTile = (h, legend) => h.page.locator(".nebula-cockpit .ck-tile", { hasText: legend }).first();
const ckCol = (h, legend) => h.page.locator(".nebula-cockpit .ck-col", { hasText: legend }).first();
const ckScroll = async (h, loc, block = "center") => {
  await loc.evaluate((e, b) => e.scrollIntoView({ behavior: "smooth", block: b }), block);
  await h.sleep(700);
};

export default [
  /* ============================== Cluster ============================== */
  {
    slug: "cluster-regions-failover",
    title: "Cluster, Regions and Failover",
    topic: "Cluster & ops",
    tags: ["cluster", "replication", "failover", "multi-region", "xdcr", "high availability", "leader follower"],
    summary:
      "A live view of the NebulaDB cluster: the leader, its within-region follower, a second region fed by cross-region replication, and the promote control for failover.",
    tab: "cluster",
    kicker: "Cluster & ops",
    intro:
      "If your search and AI features run on one database server, that server is a single point of failure. NebulaDB runs as a cluster: a leader, a follower in the same region, and a copy in a second region. This tab shows that cluster live, straight from the admin API.",
    setup: async (h) => {
      await guard(h);
      await h.waitText("healthy", 60000);
      await h.sleep(800);
    },
    segments: [
      {
        chapter: "The leader",
        say: "At the top is the node this page is talking to. It is the leader, it lives in the us-east-1 region, and it takes the writes. The line underneath is its write-ahead log position, the point every other copy follows.",
        cap: "<b>Leader</b> · us-east-1 · takes the writes · WAL tip",
        act: async (h) => {
          await hlLoc(h, h.main.locator("li", { hasText: "this node" }).first());
        },
      },
      {
        chapter: "Follower and second region",
        say: "Below it are the peers. A follower in the same region, and a node in region B. The leader probes each one and reports whether it is healthy, how many documents it holds, and how quickly it answered.",
        cap: "Peers probed live: <b>healthy</b>, document count, probe time",
        act: async (h) => {
          await hlLoc(h, h.main.locator("li", { hasText: "nebuladb-follower:8080" }).first());
          await h.sleep(2600);
          await hlLoc(h, h.main.locator("li", { hasText: "nebuladb-region-b:8080" }).first());
        },
      },
      {
        say: "The document counts are the quick integrity check. When the peers hold the same number as the leader, every copy is serving the same data.",
        cap: "Same document count on every copy → <b>peers in step</b>",
        act: async (h) => {
          await hlLoc(h, section(h, "Cluster topology"));
        },
      },
      {
        chapter: "Cross-region replication",
        say: "Cross-region replication, called X D C R, tails the leader's write-ahead log into the other region over g R P C. Each remote shows its health, its g R P C endpoint, and a count of the records it has applied. The point: if a whole region goes dark, the other region still holds a copy.",
        cap: "<b>XDCR</b>: the leader's WAL tailed into region B over gRPC",
        act: async (h) => {
          await hlLoc(h, section(h, "XDCR"));
        },
      },
      {
        say: "Replication lag shows whether this node is behind the leader's tip, in bytes. On a follower, a growing number here is the early warning before users see stale answers.",
        cap: "<b>Replication lag</b>: bytes behind the leader, and a behind flag",
        act: async (h) => {
          await hlLoc(h, section(h, "Replication lag"));
        },
      },
      {
        chapter: "Failover",
        say: "And this is the failover control. Promote follower asks the follower to take over as leader. It is a real operation on a live cluster, so we are not pressing it here. It asks for confirmation first, and it is meant for when the leader is down, or for a planned failover drill.",
        cap: "<b>Promote follower</b> → the follower becomes leader (not pressed: live cluster)",
        act: async (h) => {
          await h.top();
          await hlLoc(h, h.main.locator("button", { hasText: "Promote follower" }).first());
        },
      },
      {
        chapter: "Under the hood",
        say: "Nothing on this page is simulated. Open Show me what's happening, and you see the real calls: cluster nodes and replication, polled every few seconds, with their status and timings.",
        cap: "Live calls: <b>GET /admin/cluster/nodes</b> and <b>/admin/replication</b>",
        act: async (h) => {
          await h.hl(null);
          await openUnderTheHood(h);
        },
      },
    ],
    end: {
      say: "A leader, a follower, and a second region, all visible in one place. You can see the cluster is healthy before anyone asks, and fail over when you need to.",
      title: "One database, three copies",
      sub: "Leader, within-region follower and a second region fed by cross-region replication, all visible live.",
      stats: [["3", "nodes"], ["2", "regions"], ["1", "promote to fail over"]],
    },
  },

  /* ============================== Rebalance ============================== */
  {
    slug: "zero-downtime-rebalance",
    title: "Zero-Downtime Rebalance",
    topic: "Cluster & ops",
    tags: ["rebalance", "node swap", "bucket export", "bucket import", "home region", "zero downtime", "migration"],
    summary:
      "The building blocks for moving data between nodes without taking the service down: live replication state, a bucket export staged for import into another region, home-region write affinity and promote.",
    tab: "rebalance",
    kicker: "Cluster & ops",
    intro:
      "Sooner or later you need to move data: a node is replaced, a region is added, or a customer's data must live somewhere else. Doing that with downtime means an outage window. This tab shows the NebulaDB building blocks for moving data while the service keeps answering.",
    setup: async (h) => {
      await guard(h);
      await h.waitText("XDCR REMOTES", 60000).catch(() => h.waitText("XDCR remotes", 30000));
      await h.main.locator("select option", { hasText: "support_kb" }).first().waitFor({ state: "attached", timeout: 60000 });
      await h.sleep(800);
    },
    segments: [
      {
        chapter: "Check replication first",
        say: "Before moving anything, check the replication state. These are the same live signals as the Cluster tab: lag, whether this node is behind, and the cross-region remotes with their health.",
        cap: "Live replication: <b>lag</b>, <b>behind</b>, <b>XDCR remotes</b>",
        act: async (h) => {
          await hlLoc(h, section(h, "Live replication"));
        },
      },
      {
        chapter: "Export a bucket",
        say: "A bucket is a collection of documents with their vectors. To move one, pick it. Here, the support knowledge base. The page also reads the bucket's home region, the region allowed to accept its writes.",
        cap: "Pick a bucket → <b>support_kb</b> · home region read live",
        act: async (h) => {
          await hlLoc(h, section(h, "Bucket swap"));
          await h.sleep(800);
          await h.main.locator("select").first().selectOption("support_kb");
          await h.sleep(1200);
        },
      },
      {
        say: "Export reads every document in the bucket, with its text, metadata and embedding, from the primary. It is a read, so users keep searching while it runs. The activity log shows how many documents were exported, and at which vector dimension.",
        cap: "<b>Export</b>: documents + embeddings read from the primary, no downtime",
        act: async (h) => {
          await h.clickBtn(/^Export$/);
          await h.waitText("exported", 60000);
          await h.sleep(600);
          await hlLoc(h, section(h, "Activity"));
        },
      },
      {
        chapter: "Import into region B",
        say: "The staged export can then be imported onto the primary, or onto region B through its peer route. Because the vectors travel with the documents, nothing is re-embedded. We are not pressing Import here, because this is a shared cluster.",
        cap: "Import target <b>region-b</b> · vectors travel with the docs (Import not pressed)",
        act: async (h) => {
          await hlLoc(h, section(h, "Bucket swap"));
          await h.sleep(900);
          await hlLoc(h, h.main.locator("button", { hasText: /^Import$/ }).first());
        },
      },
      {
        chapter: "Home region and promote",
        say: "Home region is how active-active stays safe. Writes for a bucket are only accepted in its home region, and replication carries them to the others, so reads stay local. Moving a bucket's home is how traffic is switched. Promote follower covers the other case, when the leader node itself must be replaced.",
        cap: "<b>Home region</b> = write affinity · <b>Promote</b> = replace the leader",
        act: async (h) => {
          await hlLoc(h, section(h, "Home region + promote"));
        },
      },
      {
        chapter: "Under the hood",
        say: "Every step is a real admin API call. Open Show me what's happening, and the export appears as a plain GET on the bucket's export endpoint, with its status and timing.",
        cap: "<b>GET /admin/bucket/support_kb/export</b> · real calls, nothing simulated",
        act: async (h) => {
          await h.hl(null);
          await openUnderTheHood(h);
        },
      },
    ],
    end: {
      say: "Check replication, export the bucket, import it where it needs to be, and switch its home region. The data moves, and the service keeps answering.",
      title: "Move data, keep serving",
      sub: "Export, import, home region and promote: real admin APIs for moving buckets between nodes and regions.",
      stats: [["0", "re-embedding"], ["1", "GET to export"], ["2", "regions"]],
    },
  },

  /* ============================== Admin ============================== */
  {
    slug: "admin-explain-audit",
    title: "Admin: EXPLAIN, Audit and Slow Queries",
    topic: "Cluster & ops",
    tags: ["admin", "explain", "query plan", "audit log", "slow queries", "durability", "buckets", "observability"],
    summary:
      "The operator's view of NebulaDB: durable storage, live bucket stats, EXPLAIN plans for semantic SQL, the slowest queries since boot and an audit log of every write.",
    tab: "admin",
    kicker: "Cluster & ops",
    intro:
      "When a database powers your search and AI features, someone has to answer the hard questions. Is every write safe on disk? Why was that query slow? Who changed what? The Admin tab answers all three, live.",
    setup: async (h) => {
      await guard(h);
      await h.waitText("persistent", 60000);
      await h.main.locator("section", { hasText: "Audit log" }).locator("table").first().waitFor({ timeout: 60000 });
      await h.sleep(600);
    },
    segments: [
      {
        chapter: "Durability",
        say: "First, durability. This server is persistent. Every write goes to a write-ahead log on disk before it returns. You can see the log's segments and size, and where the data lives.",
        cap: "Mode <b>persistent</b> · every write logged to disk before it returns",
        act: async (h) => {
          await hlLoc(h, section(h, "Durability"));
        },
      },
      {
        say: "Take snapshot and Compact WAL are the two routine maintenance actions. A snapshot copies the state to disk, and compaction drops log segments the snapshot already covers. We leave them alone on this shared cluster.",
        cap: "<b>Snapshot</b> + <b>Compact WAL</b> — routine maintenance (not pressed here)",
        act: async (h) => {
          await hlLoc(h, h.main.locator("button", { hasText: "Take snapshot" }).first());
          await h.sleep(2500);
          await hlLoc(h, h.main.locator("button", { hasText: "Compact WAL" }).first());
        },
      },
      {
        chapter: "Buckets",
        say: "Buckets lists every collection with its live document count and the metadata keys its documents carry. It is the quickest way to see what the business has actually loaded, and which fields you can filter on.",
        cap: "Every bucket: <b>live doc count</b> + metadata keys you can filter on",
        act: async (h) => {
          await hlLoc(h, section(h, "Buckets"), "start");
          await h.sleep(1500);
          await h.scrollBy(500);
        },
      },
      {
        chapter: "EXPLAIN a semantic query",
        say: "EXPLAIN plans a query without running it. Take this one: documents about D N S failover, only in the E U region, ten rows.",
        cap: "<b>EXPLAIN</b>: plan the query without running it",
        act: async (h) => {
          await h.hl(null);
          const ta = h.main.locator("textarea").first();
          await ta.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await h.sleep(700);
          await ta.fill("SELECT id, region, text FROM docs WHERE semantic_match(content, 'dns failover') AND region = 'eu' LIMIT 10");
          await h.sleep(300);
          await hlLoc(h, ta);
        },
      },
      {
        say: "The plan shows exactly how NebulaDB splits it. The semantic match becomes a vector search on the content column. The region condition becomes an exact filter. And the limit tells retrieval how many results to ask for. One SQL query, both kinds of search.",
        cap: "<b>semantic</b> → vector search · <b>filters</b> → region = eu · <b>limit</b> 10",
        act: async (h) => {
          await h.clickBtn(/^Explain$/);
          await h.waitText('"scan"', 30000);
          const plan = h.main.locator("section", { hasText: "Parse + plan" }).first();
          for (const k of ["semantic", "filters"]) {
            const row = plan.locator("div.flex", { hasText: `"${k}"` }).last();
            await row.locator("button").first().click().catch(() => {});
            await h.sleep(300);
          }
          const pv = h.main.locator("section", { hasText: "Parse + plan" }).first();
          await hlLoc(h, pv, "start");
          await h.sleep(500);
          await h.scrollBy(260);
        },
      },
      {
        chapter: "Slow queries",
        say: "Slow queries keeps the worst offenders since boot, slowest first, with their timing, row count and full SQL. When someone says search feels slow, this is where you look first.",
        cap: "<b>Slow queries</b>: worst first, with timing, rows and the full SQL",
        act: async (h) => {
          await hlLoc(h, section(h, "Slow queries"), "start");
        },
      },
      {
        chapter: "Audit log",
        say: "And the audit log records every mutating request, newest first: when, the status, the method, the path, and who sent it. Searches, document writes and bulk loads all land here as they happen.",
        cap: "<b>Audit log</b>: every write — time, status, method, path, principal",
        act: async (h) => {
          await hlLoc(h, section(h, "Audit log"), "start");
        },
      },
    ],
    end: {
      say: "Durable writes, a plan for every query, the slowest queries, and a record of every change. Everything an operator needs, in one tab, straight from the database.",
      title: "See inside the database",
      sub: "Durability, bucket stats, EXPLAIN plans, slow queries and an audit log, live from the admin API.",
      stats: [["WAL", "durable writes"], ["EXPLAIN", "plan before you run"], ["every", "write audited"]],
    },
  },

  /* ============================== Cockpit ============================== */
  {
    slug: "mission-control-cockpit",
    title: "Mission Control Cockpit",
    topic: "Cluster & ops",
    tags: ["mission control", "cockpit", "monitoring", "dashboard", "xdcr", "data integrity", "ops", "cluster health"],
    summary:
      "NebulaDB Mission Control: one live screen for the whole cluster, with the leader, follower and second region, cross-region replication, alerts, a data-integrity check and the operator controls.",
    // The cockpit lives at /cockpit, outside the <main> shell the recorder waits
    // for, so we open the (empty) cockpit tab and navigate in setup.
    tab: "cockpit",
    linkHash: "#/cockpit",
    kicker: "Cluster & ops",
    intro:
      "When something goes wrong at two in the morning, the on-call engineer needs one screen that says whether the data is safe. Mission Control is that screen for NebulaDB: every node, every region and every alert, live.",
    setup: async (h) => {
      await guard(h);
      const peers = {
        follower: process.env.COCKPIT_FOLLOWER_URL || "http://127.0.0.1:18096",
        "region-b": process.env.COCKPIT_REGION_B_URL || "http://127.0.0.1:18097",
      };
      // Same job nginx does in prod: /peer/<id>/healthz → that peer's /healthz.
      await h.page.route(/\/peer\/(follower|region-b)\/healthz$/, async (r) => {
        const id = /\/peer\/([a-z-]+)\//.exec(r.request().url())[1];
        try {
          const res = await fetch(`${peers[id]}/healthz`, { signal: AbortSignal.timeout(3000) });
          await r.fulfill({ status: res.status, contentType: "application/json", body: await res.text() });
        } catch {
          await r.continue();
        }
      });
      await h.page.evaluate(() => {
        window.location.hash = "#/cockpit";
      });
      await h.page.waitForURL(/\/cockpit/, { timeout: 30000 });
      await h.page.waitForSelector(".nebula-cockpit .ck-status-bar", { timeout: 60000 });
      await h.card('<div style="height:10px"></div>');
      // Room below the last row so the caption never covers the integrity verdict.
      await h.page.addStyleTag({ content: ".nebula-cockpit{padding-bottom:150px}" });
      // A few polls so peers, sparkline and signal log fill in.
      await h.page.waitForFunction(() => /NOMINAL/.test(document.querySelector(".ck-pill")?.textContent ?? ""), null, { timeout: 40000 }).catch(() => {});
      await h.sleep(9000);
    },
    segments: [
      {
        chapter: "Mission status",
        say: "The status bar is the one-line answer. Mission status, the number of nodes, how many peers are healthy, whether cross-region replication is running, and the document gap between copies.",
        cap: "Mission status · nodes · healthy peers · <b>XDCR</b> · Δ docs",
        act: async (h) => {
          await h.hl(".nebula-cockpit .ck-status-bar");
        },
      },
      {
        chapter: "Leader, follower, region B",
        say: "Underneath, one tile per copy of the data. The leader, with its model, documents, region and request counts. The follower in the same region, with its documents and its gap to the leader.",
        cap: "<b>Leader</b> and within-region <b>follower</b>: documents and the gap between them",
        act: async (h) => {
          await h.hl(".nebula-cockpit .ck-top-strip .ck-tile:nth-child(1)");
          await h.sleep(3800);
          await h.hl(".nebula-cockpit .ck-top-strip .ck-tile:nth-child(2)");
        },
      },
      {
        say: "Then cross-region replication: the leader's documents flowing to region B, the number of remotes, and the replication state. Last, live load and the alerts panel.",
        cap: "<b>XDCR</b>: leader → region B · load and <b>alerts</b>",
        act: async (h) => {
          await h.hl(".nebula-cockpit .ck-top-strip .ck-tile:nth-child(3)");
          await h.sleep(4500);
          await h.hl(".nebula-cockpit .ck-top-strip .ck-tile:nth-child(4)");
        },
      },
      {
        chapter: "Readiness and events",
        say: "The readiness rail tracks the cluster from boot, through health and replication, to nominal. Below it, the latest writes from the audit log stream past as they happen.",
        cap: "Readiness rail · latest <b>audit events</b> streaming in",
        act: async (h) => {
          await h.hl(".nebula-cockpit .ck-timeline");
        },
      },
      {
        chapter: "Data integrity",
        say: "Data integrity is the proof. Documents on the leader, the follower and region B side by side, the largest gap, and the write-ahead log on disk. When every copy agrees, the verdict reads zero delta, peers aligned.",
        cap: "Leader · follower · region B documents side by side → <b>verdict</b>",
        act: async (h) => {
          await ckScroll(h, ck(h, ".ck-bottom"), "end");
          await h.hl(".nebula-cockpit .ck-bottom .ck-col:nth-child(2)");
          await h.sleep(4500);
          await ckScroll(h, ck(h, ".ck-verdict"), "center");
          await h.hl(".nebula-cockpit .ck-verdict");
        },
      },
      {
        say: "Beside it, the live signal log: every change the cockpit notices, from the leader and from replication, time-stamped.",
        cap: "<b>Live signal log</b>: leader and replication signals, time-stamped",
        act: async (h) => {
          await h.hl(".nebula-cockpit .ck-bottom .ck-col:nth-child(1)");
        },
      },
      {
        chapter: "Mission controls",
        say: "And the mission controls. Snapshot, compact the log, and promote the follower all act on the real cluster, so we do not press them on this shared environment. Refresh, and the links to the Cluster, Rebalance and Admin tabs, take you straight to the detail.",
        cap: "<b>Snapshot</b> · <b>Compact WAL</b> · <b>Promote</b> are real (not pressed) · links to detail",
        act: async (h) => {
          await h.hl(".nebula-cockpit .ck-bottom .ck-col:nth-child(3)");
        },
      },
    ],
    end: {
      say: "One screen for the whole cluster. Every copy of the data, replication across regions, live alerts, and proof the copies agree.",
      title: "The whole cluster, one screen",
      sub: "Leader, follower and region B, cross-region replication, alerts and a data-integrity verdict, polled live.",
      stats: [["3", "copies of the data"], ["4 s", "live polling"], ["1", "integrity verdict"]],
    },
  },
];
