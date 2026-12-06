// Core tabs: executive overview, ingestion, vector search, SQL, hybrid, enterprise search.

/** Outline a Playwright locator (scrolls it into view first). */
const mark = async (h, loc, block = "center") => {
  const el = loc.first();
  await el.evaluate((e, b) => e.scrollIntoView({ behavior: "smooth", block: b }), block);
  await h.sleep(650);
  await h.page.evaluate(() => document.querySelectorAll(".tour-hl").forEach((e) => e.classList.remove("tour-hl")));
  await el.evaluate((e) => e.classList.add("tour-hl"));
};

/** The rounded panel/card that contains `text` (closest section-level box). */
const box = (h, text, cls = "card") => h.main.locator(`div.${cls}, section.${cls}`, { hasText: text }).last();

const mainScroll = (h, y) =>
  h.page.evaluate((v) => document.querySelector("main")?.scrollTo({ top: v, behavior: "smooth" }), y);

const RUNBOOK = `EU region failover runbook. When the EU region becomes degraded, the on-call engineer first confirms the problem from two independent signals: the external health checks and the error rate on the API gateway. One red dashboard is not enough to move customer traffic.

Step one: freeze deploys. Pause every pipeline that targets the EU cluster so nobody ships a change while traffic is moving. Post in the incident channel who is in charge.

Step two: shift traffic. Lower the DNS weight for the EU load balancer to zero. Records use a sixty second TTL, so most clients move to the London standby within two minutes. Watch the standby's latency and error rate while it takes the extra load.

Step three: protect the data. Check replication lag on the primary database before promoting the standby. If lag is above thirty seconds, wait, or accept that recent writes may need to be replayed from the write-ahead log.

Step four: tell customers. Update the status page within fifteen minutes, even if the only news is that the team is working on it.

Failing back happens only after the EU region has been healthy for one hour. Restore the DNS weight in steps of twenty five percent and keep the incident open until the post-incident review is booked.`;

/* ------------------------------ SQL helpers ------------------------------ */
const SQL_LOGIN = `SELECT ticket_id, subject, plan, priority FROM support_tickets
 WHERE semantic_match(text, 'customer cannot log in')
 LIMIT 5`;
const SQL_LOGIN_ENT = `SELECT ticket_id, subject, plan, priority FROM support_tickets
 WHERE semantic_match(text, 'customer cannot log in')
   AND plan = 'enterprise'
 LIMIT 5`;
const SQL_AGG = `SELECT plan, COUNT(*) AS tickets, AVG(resolution_minutes) AS avg_minutes
 FROM support_tickets
 WHERE semantic_match(text, 'login and sign-in problems')
 GROUP BY plan ORDER BY tickets DESC LIMIT 5`;
const SQL_EXPLAIN = `EXPLAIN ANALYZE SELECT ticket_id, subject, plan FROM support_tickets
 WHERE semantic_match(text, 'customer cannot log in')
   AND plan = 'enterprise'
 LIMIT 5`;

const runSql = async (h, sql) => {
  await h.top();
  const ta = h.main.locator("textarea").first();
  await ta.fill("");
  await h.type("main textarea", sql, 12);
  await h.clickBtn(/^Run$/);
  await h.waitIdle();
};

/** Expand the first `n` collapsed JSON nodes inside a panel. */
const expand = async (h, panel, n) => {
  for (let i = 0; i < n; i++) {
    const b = panel.locator('button[title="expand"]').first();
    if (!(await b.count())) break;
    await b.click();
    await h.sleep(250);
  }
};

const runHybrid = async (h, preset) => {
  await h.top();
  await h.clickBtn(preset);
  await h.sleep(600);
  await h.clickBtn("Run hybrid");
  await h.waitIdle();
  await h.main.getByText("Hybrid (SQL + semantic)").first().waitFor({ timeout: 60000 });
};

export default [
  /* ======================================================================= */
  {
    slug: "executive-demo",
    title: "NebulaDB in five minutes",
    topic: "Overview",
    tags: ["overview", "executive demo", "what is nebuladb", "vector database", "sql", "rag", "ai agents", "enterprise ai"],
    summary:
      "What NebulaDB is — one database for documents, vectors, SQL, RAG and agents — and a tour of the executive dashboard: live statistics, how the pieces fit, the real corpus and the API calls behind it.",
    tab: "executive",
    kicker: "Overview",
    intro:
      "NebulaDB is one database for enterprise AI. Documents, vectors, SQL and cited AI answers live in a single engine, so there's no separate document store, vector database and search service to keep in sync. Here's the short story.",
    setup: async (h) => {
      await h.waitText("Live statistics", 60000);
      await h.sleep(3000);
    },
    segments: [
      {
        chapter: "One database for enterprise AI",
        say: "The executive demo opens with the promise: store, search and automate your data with SQL, JSON, vectors, RAG and AI agents, on one cluster.",
        cap: "<b>One database</b> for SQL, JSON, vectors, RAG and agents",
        act: async (h) => {
          await h.top();
          await mark(h, h.main.locator("section.card").first());
        },
      },
      {
        say: "The bar at the top is live: the embedding model this server runs, its vector size, and how many documents it holds right now.",
        cap: "Live: <b>nomic-embed-text</b> · 768 dimensions · document count",
        act: (h) => mark(h, h.page.locator("header span.rounded-full", { hasText: "dim" })),
      },
      {
        say: "Each button opens a working demo on the same engine: cited answers, fraud neighbours, recommendations, support desks and AI agents.",
        cap: "Every button opens a <b>working demo</b> on the same engine",
        act: (h) => mark(h, h.main.locator("section.card div.flex-wrap").first()),
      },
      {
        chapter: "Live numbers, labelled honestly",
        say: "Live statistics refresh every five seconds. Documents, embeddings and RAG queries come straight from the server, and each tile names the endpoint it read.",
        cap: "<b>LIVE</b> tiles read the server's own endpoints",
        act: async (h) => {
          await h.hl(null);
          await mark(h, h.main.locator("div.card", { hasText: "GET /healthz" }).first());
        },
      },
      {
        say: "Cluster-wide figures one node can't measure, like queries per second, come from a simulator, and are badged simulated. Nothing here passes off an invented number as a measurement.",
        cap: "<b>SIMULATED</b> tiles are badged — never passed off as measurements",
        act: (h) => mark(h, h.main.locator("div.card", { hasText: "Queries / sec" }).first()),
      },
      {
        chapter: "How the pieces fit",
        say: "Here's how it fits together. Documents, tickets and policies go into NebulaDB. The same corpus is queried as SQL, JSON and vectors. Retrieval blends keyword and vector search, RAG turns the best passages into answers with citations, and AI agents call it all as tools, over MCP.",
        cap: "Data → NebulaDB → <b>SQL + JSON + vectors</b> → retrieval → RAG → agents",
        act: async (h) => {
          await h.hl(null);
          const panel = box(h, "How the pieces fit");
          await mark(h, panel);
          const items = panel.locator("li");
          const n = await items.count();
          for (let i = 0; i < n; i++) {
            await h.sleep(1900);
            await items.nth(i).evaluate((e) => {
              document.querySelectorAll(".tour-hl").forEach((x) => x.classList.remove("tour-hl"));
              e.classList.add("tour-hl");
            });
          }
        },
      },
      {
        chapter: "Real data, kept safe",
        say: "The corpus panel lists the real buckets on this server, with live chunk counts. Next to it, durability: storage is persistent, with a write-ahead log.",
        cap: "Real buckets · persistent storage · <b>write-ahead log</b>",
        act: async (h) => {
          await h.hl(null);
          await mark(h, box(h, "Buckets and live document counts"));
          await h.sleep(4500);
          await mark(h, box(h, "WAL and persistence"));
        },
      },
      {
        chapter: "Nothing hidden",
        say: "To see the machinery, open: show me what's happening. It lists the real API calls this page just made.",
        cap: "<b>Show me what's happening</b> — the real API calls behind the page",
        act: async (h) => {
          await h.hl(null);
          await h.clickBtn("Show me what's happening");
          await h.sleep(800);
          await h.scrollBy(400);
        },
      },
      {
        say: "Open one, and there's the raw server response: the model, the vector size and the document count. Every number here can be checked.",
        cap: "Open a call → the <b>raw server response</b>",
        act: async (h) => {
          const call = h.main.locator("button", { hasText: "/healthz" }).first();
          await call.waitFor({ timeout: 20000 });
          await call.click();
          await h.sleep(700);
          await mark(h, h.main.locator("div.rounded.border", { hasText: "/healthz" }).first(), "start");
        },
      },
    ],
    end: {
      say: "One engine for documents, vectors, SQL, retrieval and agents. Pick any video in the library to see each piece in detail.",
      title: "One database for enterprise AI",
      sub: "Documents, vectors, SQL, RAG and agents on one engine — every number labelled live or simulated.",
      stats: [["1", "engine"], ["768-d", "real embeddings"], ["SQL + vectors", "one corpus"]],
    },
  },

  /* ======================================================================= */
  {
    slug: "ingest-chunk-embed",
    title: "Ingest, chunk and embed a document",
    topic: "Vector search",
    tags: ["ingest", "chunking", "embeddings", "upsert", "documents", "metadata", "vector index", "rag pipeline"],
    summary:
      "Paste a long runbook into NebulaDB: one call splits it into chunks, embeds each one and indexes it with its metadata — then a semantic search finds the right paragraph straight away.",
    tab: "documents",
    kicker: "Vector search",
    intro:
      "Before an AI assistant can answer from your documents, the documents have to go in. NebulaDB takes a long piece of text, splits it into chunks, turns each chunk into a vector, and indexes it, all in one call. Here's what that looks like.",
    setup: async (h) => {
      await h.waitText("Ingest a document", 60000);
    },
    segments: [
      {
        chapter: "Paste a document",
        say: "We'll ingest a runbook: what the on-call team does when the EU region fails. Chunked document mode, into the docs bucket, with a document id.",
        cap: "Chunked mode · bucket <b>docs</b> · a document id",
        act: async (h) => {
          await h.clickBtn("Chunked document");
          await h.type('main input[placeholder="e.g. zt-overview"]', "eu-failover-runbook", 45);
        },
      },
      {
        say: "Paste the text, about twelve hundred characters, and add metadata as JSON: region EU, owner platform. The metadata is stored with every chunk, so you can filter on it later in SQL.",
        cap: "Metadata is stored with <b>every chunk</b> — filterable in SQL later",
        act: async (h) => {
          const ta = h.main.locator("textarea").first();
          await ta.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await ta.fill(RUNBOOK);
          await h.sleep(900);
          const meta = h.main.locator('input[placeholder*="region"]').first();
          await meta.fill("");
          await meta.pressSequentially('{"region": "eu", "owner": "platform", "kind": "runbook"}', { delay: 35 });
          await mark(h, meta);
        },
      },
      {
        chapter: "What the server does",
        say: "The panel on the right lists what happens next, in order. The server splits the text into chunks of about five hundred characters, with a small overlap so context isn't lost at a cut. It embeds every chunk in one batch, then writes each into the vector index, keyed by the document id and a chunk number.",
        cap: "Split → <b>embed in one batch</b> → index as doc_id#i",
        act: (h) => mark(h, box(h, "What happens to this text")),
      },
      {
        say: "On this server the embedding model is nomic embed text. Every chunk becomes seven hundred and sixty-eight numbers that capture its meaning.",
        cap: "Embeddings: <b>nomic-embed-text</b>, 768 dimensions",
        act: (h) => mark(h, h.page.locator("header span.rounded-full", { hasText: "dim" })),
      },
      {
        chapter: "One call does the lot",
        say: "Click upsert. One request validates the text, chunks it, embeds it and indexes it.",
        cap: "<b>POST /api/v1/bucket/docs/document</b> — one request",
        act: async (h) => {
          await h.hl(null);
          await h.clickBtn(/^Upsert$/);
          await h.waitText("Chunked into", 90000);
        },
      },
      {
        say: "Back comes the result: three chunks under docs, slash, eu failover runbook. Upsert it again and the old chunks are replaced, not duplicated, so re-ingesting a changed document is safe.",
        cap: "<b>3 chunks</b> — re-upsert replaces them, never duplicates",
        act: (h) => mark(h, h.main.getByText("Chunked into")),
      },
      {
        chapter: "Searchable straight away",
        say: "Now switch to semantic search, and ask in different words: keeping users informed while the service is down.",
        cap: "Search the same bucket, <b>in different words</b>",
        act: async (h) => {
          await h.hl(null);
          await h.page.evaluate(() => {
            location.hash = "#/tab/search";
          });
          await h.waitText("Semantic search", 30000);
          await h.sleep(600);
          await h.type('main input[placeholder="Ask something in natural language…"]', "keeping users informed while the service is down", 30);
          await h.clickBtn(/^Search$/);
          await h.waitIdle();
        },
      },
      {
        say: "The top hit is chunk two of the runbook: the step about updating the status page. Not the whole document, just the passage that answers the question.",
        cap: "Top hit: <b>eu-failover-runbook#2</b> — the status-page step",
        act: async (h) => {
          await h.main.getByText("docs/eu-failover-runbook#2").first().waitFor({ timeout: 30000 });
          await mark(h, h.main.locator("div.card", { hasText: "docs/eu-failover-runbook#2" }).first());
        },
      },
    ],
    end: {
      say: "Paste, chunk, embed and index in one call. The new text is searchable straight away, and its metadata is ready for filters.",
      title: "From document to searchable in one call",
      sub: "Server-side chunking, batch embeddings and indexing — with metadata on every chunk.",
      stats: [["1", "API call"], ["3", "chunks"], ["768-d", "vectors per chunk"]],
    },
  },

  /* ======================================================================= */
  {
    slug: "semantic-vector-search",
    title: "Semantic vector search",
    topic: "Vector search",
    tags: ["semantic search", "vector search", "embeddings", "top-k", "similarity", "hybrid", "bm25", "explain"],
    summary:
      "Ask a help-centre knowledge base a question in your own words and get the article that means the same thing — with distance scores, top-k, an EXPLAIN of every stage, and hybrid keyword search for exact codes.",
    tab: "search",
    kicker: "Vector search",
    intro:
      "Keyword search only finds the words you typed, and customers rarely use your words. Semantic search compares meaning. NebulaDB turns the question into a vector, and finds the passages closest to it.",
    setup: async (h) => {
      await h.waitText("Semantic search", 60000);
    },
    segments: [
      {
        chapter: "Ask in your own words",
        say: "Here's a help-centre knowledge base: the support K B bucket. A customer writes: my phone was stolen and now I cannot sign in. We ask for the top three matches.",
        cap: "Bucket <b>support_kb</b> · the customer's own words · top_k 3",
        act: async (h) => {
          await h.type('main input[placeholder="Ask something in natural language…"]', "my phone was stolen and now I cannot sign in", 28);
          await h.type('main input[placeholder="docs"]', "support_kb", 40);
          const k = h.main.locator('input[type="number"]').first();
          await k.fill("3");
        },
      },
      {
        say: "The top answer is the article on being locked out of two-factor authentication. The question never mentions two-factor, but that's what it's about.",
        cap: "Top hit: <b>2FA recovery</b> — matched on meaning",
        act: async (h) => {
          await h.clickBtn(/^Search$/);
          await h.waitIdle();
          await h.main.getByText("support_kb/KB-").first().waitFor({ timeout: 30000 });
          await mark(h, h.main.locator("div.card", { hasText: "support_kb/" }).first());
        },
      },
      {
        chapter: "Reading the scores",
        say: "Each hit carries a score. In vector mode it's a distance, so lower means closer, and the hits come back closest first. Top k sets how many you get.",
        cap: "score = <b>distance</b> — lower is closer",
        act: async (h) => {
          await h.top();
          await mark(h, h.main.getByText("score = distance"));
        },
      },
      {
        chapter: "See how it was found",
        say: "Tick explain and run it again. NebulaDB shows its working: the question was turned into a seven hundred and sixty-eight dimension vector by nomic embed text, then every vector in the bucket was scored, and the top three kept.",
        cap: "<b>EXPLAIN ANALYZE</b>: embed the question → scan the bucket → keep top 3",
        act: async (h) => {
          await h.hl(null);
          await h.main.getByLabel("Explain").check();
          await h.clickBtn(/^Search$/);
          await h.waitIdle();
          await h.main.getByText("EXPLAIN ANALYZE").first().waitFor({ timeout: 30000 });
          await mark(h, box(h, "How this search arrived"), "start");
        },
      },
      {
        say: "Why ranked shows each hit's distance and similarity, so a surprising result can be explained rather than guessed at.",
        cap: "<b>Why ranked</b>: distance and similarity per hit",
        act: async (h) => {
          await h.main.locator('button[role="tab"]', { hasText: "Why ranked" }).first().click();
          await h.sleep(600);
          await mark(h, box(h, "How this search arrived"), "start");
        },
      },
      {
        chapter: "Exact codes: go hybrid",
        say: "Meaning isn't everything. Support teams also search for exact codes, like error four two nine. Tick hybrid, and NebulaDB blends vector similarity with keyword relevance, in one query.",
        cap: "<b>Hybrid</b> = vector similarity + BM25 keyword relevance",
        act: async (h) => {
          await h.hl(null);
          await h.top();
          await h.type('main input[placeholder="Ask something in natural language…"]', "HTTP 429 errors", 40);
          await h.main.getByLabel("Hybrid").check();
          await h.clickBtn(/^Search$/);
          await h.waitIdle();
          await h.main.getByText("support_kb/KB-").first().waitFor({ timeout: 30000 });
        },
      },
      {
        say: "The rate-limits article comes out on top, well clear of the rest. The score is now a fused relevance, where higher is better.",
        cap: "Fused score — <b>higher is better</b>",
        act: async (h) => {
          await mark(h, h.main.getByText("score = fused"));
          await h.sleep(2500);
          await mark(h, h.main.locator("div.card", { hasText: "support_kb/" }).first());
        },
      },
      {
        say: "And the explain panel now shows both scans, vector and keyword, and how they were fused into one ranking.",
        cap: "Vector scan + keyword scan → <b>fusion</b>",
        act: async (h) => {
          await h.main.locator('button[role="tab"]', { hasText: "Pipeline" }).first().click().catch(() => {});
          await mark(h, box(h, "How this search arrived"), "start");
        },
      },
    ],
    end: {
      say: "Ask in plain words, get the passages that mean the same thing, and see exactly how each one was ranked. Add keywords when exact terms matter.",
      title: "Search by meaning",
      sub: "Vectors for meaning, BM25 for exact terms, and an EXPLAIN for every result.",
      stats: [["768-d", "query vectors"], ["top-k", "you choose"], ["vector + BM25", "hybrid in one call"]],
    },
  },

  /* ======================================================================= */
  {
    slug: "sql-workbench",
    title: "SQL workbench: semantic_match in SQL",
    topic: "SQL",
    tags: ["sql", "semantic_match", "where filter", "group by", "aggregates", "explain analyze", "query plan"],
    summary:
      "Query 40 support tickets with plain SQL plus one function, semantic_match: rank by meaning, filter by plan, aggregate with GROUP BY and AVG, and read EXPLAIN ANALYZE in plain English.",
    tab: "sql",
    kicker: "SQL",
    intro:
      "Most teams already speak SQL. NebulaDB lets them query documents with it, and adds one function, semantic match, that ranks rows by meaning. Filters, grouping and aggregates work the way you'd expect.",
    setup: async (h) => {
      await h.waitText("SQL console", 60000);
      const cb = h.main.getByLabel("Explain");
      if (await cb.isChecked()) await cb.uncheck();
    },
    segments: [
      {
        chapter: "Search by meaning in SQL",
        say: "This bucket holds forty support tickets. We ask for the five tickets closest in meaning to: customer cannot log in.",
        cap: "<b>semantic_match</b>(text, 'customer cannot log in')",
        act: (h) => runSql(h, SQL_LOGIN),
      },
      {
        say: "The top hit is a site-down login ticket, followed by two-factor and single sign-on problems. They're worded differently, but they're all about getting in. The score column is the vector distance: lower is closer.",
        cap: "Ranked by meaning · <b>score</b> = distance, lower is closer",
        act: (h) => mark(h, box(h, "Click a row to inspect raw JSON")),
      },
      {
        chapter: "Add a filter",
        say: "Now add an ordinary WHERE clause: plan equals enterprise. The filter runs inside the index scan, so only enterprise tickets are scored.",
        cap: "… <b>AND plan = 'enterprise'</b>",
        act: (h) => runSql(h, SQL_LOGIN_ENT),
      },
      {
        say: "Same question, now only enterprise customers. The single sign-on tickets rise to the top, and every row says enterprise.",
        cap: "Every row: <b>plan = enterprise</b>",
        act: (h) => mark(h, box(h, "Click a row to inspect raw JSON")),
      },
      {
        chapter: "Aggregates over meaning",
        say: "Group by and averages work too. Take the tickets closest to sign-in problems, count them per plan, and average how long they took to resolve.",
        cap: "<b>GROUP BY</b> plan · COUNT · AVG(resolution_minutes)",
        act: (h) => runSql(h, SQL_AGG),
      },
      {
        say: "One query gives a support manager a breakdown by plan, with the average resolution time beside each.",
        cap: "Ticket count and <b>average minutes to resolve</b>, per plan",
        act: (h) => mark(h, box(h, "Click a row to inspect raw JSON")),
      },
      {
        chapter: "EXPLAIN ANALYZE",
        say: "Put EXPLAIN ANALYZE in front of the filtered query, and NebulaDB prints the plan it actually ran, in plain English.",
        cap: "<b>EXPLAIN ANALYZE</b> — the plan that actually ran",
        act: async (h) => {
          await runSql(h, SQL_EXPLAIN);
          await h.main.getByText("psql-style output").first().waitFor({ timeout: 30000 });
        },
      },
      {
        say: "It embedded the question, walked the forty tickets, skipped the ones that failed the filter before scoring them, scored the rest exactly, and kept the top five. No guessing why a query is slow, or why rows are missing.",
        cap: "Filter <b>before</b> scoring · exact scan · top 5 kept",
        act: async (h) => {
          await mark(h, box(h, "psql-style output"), "start");
          await h.sleep(1500);
          await mark(h, h.main.locator("pre", { hasText: "Exact bucket vector scan" }).first(), "center");
        },
      },
    ],
    end: {
      say: "SQL your team already knows, with ranking by meaning built in, filters that run inside the index, and a plan you can read.",
      title: "SQL that understands meaning",
      sub: "semantic_match, WHERE, GROUP BY and EXPLAIN ANALYZE over the same documents.",
      stats: [["1", "function: semantic_match"], ["WHERE · GROUP BY", "plain SQL"], ["EXPLAIN", "in plain English"]],
    },
  },

  /* ======================================================================= */
  {
    slug: "hybrid-sql-vector",
    title: "Hybrid queries: SQL filters plus vector search",
    topic: "Hybrid search",
    tags: ["hybrid query", "sql", "vector search", "metadata filter", "semantic_match", "group by", "where clause"],
    summary:
      "One SQL query ranks documents by meaning and filters them by region or owner, shown side by side with a plain semantic search that has no filter.",
    tab: "hybrid",
    kicker: "Hybrid search",
    intro:
      "Real questions come with conditions. Find documents about DNS failover, but only for the EU region. Many stacks answer that with a vector database and a separate SQL database, glued together in code. NebulaDB does it in one query.",
    setup: async (h) => {
      await h.waitText("Hybrid query", 60000);
    },
    segments: [
      {
        chapter: "One query, two jobs",
        say: "This query does both jobs. Semantic match ranks the docs bucket by meaning, for DNS failover, and the WHERE clause keeps only rows where region is EU.",
        cap: "<b>semantic_match</b> ranks by meaning · <b>WHERE region = 'eu'</b> filters",
        act: async (h) => {
          await h.clickBtn("EU docs about DNS failover");
          await mark(h, h.main.locator("pre").first());
        },
      },
      {
        say: "Run it. Alongside, the tab runs a plain semantic search with no filter, so we can compare the two.",
        cap: "Hybrid query + plain semantic search, <b>side by side</b>",
        act: async (h) => {
          await h.hl(null);
          await h.clickBtn("Run hybrid");
          await h.waitIdle();
          await h.main.getByText("Hybrid (SQL + semantic)").first().waitFor({ timeout: 60000 });
          await h.scrollToText("Hybrid (SQL + semantic)", "start");
        },
      },
      {
        chapter: "What the filter removes",
        say: "On the left, the hybrid query. Open a row and there's region EU, and the WHERE clause guarantees every row has it: the DNS failover note first, then a chunk of the EU failover runbook.",
        cap: "Hybrid: every row is <b>region = eu</b>",
        act: async (h) => {
          const left = box(h, "SQL retrieves then filters");
          await mark(h, left, "start");
          await expand(h, left, 4);
        },
      },
      {
        say: "On the right, plain semantic search has no filter and no bucket. Its ten hits come from across the whole database: a test note from a US region, a patent abstract. Relevant to DNS, but not what was asked.",
        cap: "Plain semantic: <b>10 hits from everywhere</b>, no region rule",
        act: async (h) => {
          const right = box(h, "Just semantic_match");
          await mark(h, right, "start");
          await expand(h, right, 8);
          await right.locator("div.overflow-x-auto").first().evaluate((e) => e.scrollBy({ top: 140, behavior: "smooth" })).catch(() => {});
        },
      },
      {
        chapter: "Aggregates on retrieved rows",
        say: "Hybrid queries can aggregate too. Take the documents that match incident, group them by region, and count them.",
        cap: "<b>GROUP BY region</b> · COUNT(*) over the semantic matches",
        act: async (h) => {
          await h.hl(null);
          await runHybrid(h, "Top 3 incident reports by region");
          const left = box(h, "SQL retrieves then filters");
          await mark(h, left, "start");
          await expand(h, left, 3);
        },
      },
      {
        say: "Each row is a region with its count, worked out by the database, not by code in your app.",
        cap: "Counts per region, <b>computed in the database</b>",
        act: (h) => h.sleep(500),
      },
      {
        chapter: "Filter by owner",
        say: "Or narrow retrieval to one team's documents: zero-trust material, owned by the platform team. Same pattern, a different column.",
        cap: "<b>AND owner = 'platform'</b>",
        act: async (h) => {
          await h.hl(null);
          await runHybrid(h, "Zero-trust docs owned by platform");
          await mark(h, h.main.locator("pre").first());
        },
      },
      {
        say: "Open the top row: the zero-trust overview, owned by platform. Rows from any other team never make it into the result.",
        cap: "Top row: <b>zt-overview</b> · owner = platform",
        act: async (h) => {
          const left = box(h, "SQL retrieves then filters");
          await mark(h, left, "start");
          await expand(h, left, 2);
        },
      },
    ],
    end: {
      say: "Meaning and business rules in one SQL query. Fewer moving parts, one place to secure, and results that respect your filters.",
      title: "Meaning and conditions in one query",
      sub: "semantic_match for relevance, WHERE and GROUP BY for the rules — one request, one engine.",
      stats: [["1", "query"], ["SQL + vectors", "same engine"], ["WHERE", "on metadata"]],
    },
  },

  /* ======================================================================= */
  {
    slug: "enterprise-hybrid-search",
    title: "Azure AI Search–compatible hybrid search",
    topic: "Hybrid search",
    tags: ["azure ai search", "enterprise search", "hybrid search", "odata filter", "bm25", "search.score", "migration"],
    summary:
      "Run Azure AI Search–style requests against NebulaDB: hybrid keyword-plus-vector ranking, @search.score results, an explanation of every ranking and OData filters.",
    tab: "enterprise",
    kicker: "Hybrid search",
    intro:
      "Many teams already build on Azure AI Search. NebulaDB speaks the same API: the same search endpoint, query types, OData filters, and at-search-dot-score in the results. So an existing client can talk to NebulaDB using the requests it already sends.",
    setup: async (h) => {
      await h.waitText("Enterprise search", 60000);
      // Warm the query-embedding cache so results land while the narration describes them.
      await h.page.evaluate(async () => {
        for (const body of [
          { search: "customer was charged twice for one invoice", top: 5, queryType: "simple", explain: true },
          { search: "customer was charged twice for one invoice", top: 10, queryType: "simple", filter: "category eq 'billing'", explain: true },
        ]) {
          await fetch("/api/v1/azure-search/indexes/support_kb/docs/search", {
            method: "POST",
            headers: { "content-type": "application/json", "X-Nebula-Search-Backend": "native" },
            body: JSON.stringify(body),
          }).catch(() => {});
        }
      });
    },
    segments: [
      {
        chapter: "Same API, your data",
        say: "We point the request at the support K B index, a help-centre knowledge base, and ask: customer was charged twice for one invoice. Query type simple, which in NebulaDB means hybrid: keyword plus vector.",
        cap: "index <b>support_kb</b> · queryType <b>simple</b> = hybrid",
        act: async (h) => {
          await h.type("main input >> nth=0", "customer was charged twice for one invoice", 25);
          await h.type("main input >> nth=1", "support_kb", 40);
          await h.main.locator("select").first().selectOption("simple");
          await h.sleep(400);
          await mark(h, box(h, "Azure AI Search–compatible API"));
          await h.sleep(2500);
          await h.hl(null);
          await h.clickBtn(/^Search$/);
        },
      },
      {
        say: "Results come back in Azure's shape: an id, the content, and at-search-dot-score for each hit. Invoicing articles lead, because the question mentions an invoice.",
        cap: "Azure-shaped results: <b>id · content · @search.score</b>",
        act: async (h) => {
          await h.main.getByText("@search.score=").first().waitFor({ timeout: 90000 });
          await h.waitIdle();
          await mark(h, h.main.locator("li", { hasText: "@search.score=" }).first());
        },
      },
      {
        chapter: "Why each hit ranked",
        say: "Explain is on, so NebulaDB shows its working. It embedded the question, ran a vector scan and a keyword scan over the same articles, then fused the two scores, half and half.",
        cap: "Vector scan + keyword scan → <b>fused 50/50</b>",
        act: async (h) => {
          await h.hl(null);
          await mark(h, box(h, "How this search arrived"), "start");
        },
      },
      {
        say: "Why ranked breaks each hit down: its vector similarity, its keyword score, and the words that matched.",
        cap: "<b>Why ranked</b>: vector, BM25 and matched terms per hit",
        act: async (h) => {
          await h.main.locator('button[role="tab"]', { hasText: "Why ranked" }).first().click();
          await h.sleep(600);
          await mark(h, box(h, "How this search arrived"), "start");
        },
      },
      {
        chapter: "Filter like Azure",
        say: "Now add an OData filter, category eq billing, and widen top to ten.",
        cap: "OData filter: <b>category eq 'billing'</b>",
        act: async (h) => {
          await h.hl(null);
          await h.top();
          await h.type('main input[placeholder="optional"]', "category eq 'billing'", 40);
          await h.main.locator('input[type="number"]').first().fill("10");
          await h.clickBtn(/^Search$/);
        },
      },
      {
        say: "Only billing articles come back: refunds and credits, and plan changes. Exactly where a double charge belongs.",
        cap: "Billing only: <b>refunds</b> and <b>plan changes</b>",
        act: async (h) => {
          await h.main.locator("li", { hasText: "KB-106" }).first().waitFor({ timeout: 90000 });
          await h.waitIdle();
          await mark(h, h.main.locator("ul").first(), "center");
        },
      },
      {
        chapter: "The raw response",
        say: "And the raw JSON is what an Azure AI Search client expects: an at-odata-dot-count, and a value array of hits.",
        cap: "Raw JSON: <b>@odata.count</b> + <b>value[]</b>",
        act: async (h) => {
          await h.hl(null);
          const sum = h.main.locator("summary", { hasText: "raw JSON" }).first();
          await sum.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "start" }));
          await h.sleep(600);
          await sum.click();
          await h.sleep(800);
          await mark(h, h.main.locator("details").first(), "start");
        },
      },
    ],
    end: {
      say: "Azure AI Search–compatible hybrid search, running natively on NebulaDB, with every ranking explained.",
      title: "Azure-compatible search, natively",
      sub: "The request shape your client already sends — hybrid ranking, OData filters and an explanation for every hit.",
      stats: [["Azure-shaped", "requests and results"], ["vector + BM25", "fused ranking"], ["OData", "filters"]],
    },
  },
];
