// Industry use cases — all rendered by src/usecases/UseCaseDemo.tsx from a spec.

/* ---------------------------- shared helpers ---------------------------- */
const clear = (h) => h.hl(null);

/** Scroll a locator into view and outline it. */
const mark = async (h, loc, block = "center") => {
  await clear(h);
  await loc.evaluate((e, b) => e.scrollIntoView({ behavior: "smooth", block: b }), block);
  await h.sleep(700);
  await loc.evaluate((e) => e.classList.add("tour-hl"));
};

/** Pick a scenario chip, then Run, and wait for the results panel. */
const run = async (h, scenario) => {
  await clear(h);
  await h.top();
  await h.clickBtn(scenario);
  await h.sleep(600);
  await h.clickBtn(/^Run$/);
  await h.waitIdle();
  await h.main.getByText(/matches · ranked by semantic similarity/).first().waitFor({ timeout: 60000 });
  await h.sleep(300);
};

/** Click Run again (after changing a filter). */
const rerun = async (h) => {
  await h.clickBtn(/^Run$/);
  await h.waitIdle();
  await h.sleep(500);
};

/** The pipeline-trace row holding the SQL. */
const sqlRow = (h) => h.main.locator("li", { has: h.page.locator("pre", { hasText: "semantic_match" }) }).first();
const showSql = (h) => mark(h, sqlRow(h));

const panel = (h, title) => h.main.locator("section.card", { has: h.page.locator("h3", { hasText: title }) }).first();
const firstHit = (h) => h.main.locator("ul.space-y-2 > li").first();
const hitById = (h, id) => h.main.locator("ul.space-y-2 > li", { hasText: id }).first();

const setSelect = async (h, label, value) => {
  const sel = h.main.locator("label", { hasText: label }).locator("select").first();
  await sel.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
  await h.sleep(500);
  await sel.selectOption(value);
  await sel.evaluate((e) => e.classList.add("tour-hl"));
  await h.sleep(700);
};

const setNumber = async (h, label, value) => {
  const inp = h.main.locator("label", { hasText: label }).locator("input").first();
  await inp.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
  await h.sleep(500);
  await inp.click();
  await inp.fill("");
  await inp.pressSequentially(String(value), { delay: 60 });
  await inp.evaluate((e) => e.classList.add("tour-hl"));
  await h.sleep(600);
};

/** Send a chat question without scrolling (React-safe value set + form submit),
 *  so the answer streams while the narration covers the SQL and the hits. */
const askQuiet = async (h, q) => {
  await h.page.locator('input[aria-label="Chat message"]').waitFor({ state: "attached" });
  await h.page.evaluate((text) => {
    const el = document.querySelector('input[aria-label="Chat message"]');
    const set = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value").set;
    set.call(el, text);
    el.dispatchEvent(new Event("input", { bubbles: true }));
  }, q);
  await h.sleep(300);
  await h.page.evaluate(() => document.querySelector('input[aria-label="Chat message"]').form.requestSubmit());
};

/** Wait for the chat answer to finish streaming. */
const answered = async (h, chatTitle) => {
  await h.main.getByText(/total \d+ ms/).first().waitFor({ timeout: 150000 });
  await h.sleep(300);
  await mark(h, panel(h, chatTitle), "start");
};

/** Expand the answer's source list. */
const openSources = async (h) => {
  const b = h.main.getByRole("button", { name: /\d+ sources?/ }).first();
  await b.click();
  await h.sleep(600);
  await mark(h, b);
};

const seeded = (h) => h.main.getByText(/ready\.|Seeded \d+/).first().waitFor({ timeout: 180000 });

export default [
  /* ------------------------------ earnings ------------------------------ */
  {
    slug: "earnings-analyst",
    title: "Earnings Analyst",
    topic: "Industry use cases",
    tags: ["earnings calls", "equity research", "transcripts", "rag", "citations", "finance", "metadata filters"],
    summary:
      "Ask a research question over earnings-call excerpts, scoped by ticker or quarter in one SQL query, then get a short research note where every figure is cited to a transcript excerpt.",
    tab: "earnings",
    kicker: "Industry use cases · Finance",
    intro:
      "Every quarter, analysts read call after call to find what management actually said about margins, guidance and risk. Here, earnings-call excerpts live in NebulaDB with their ticker and quarter. Ask in plain English, scope it with filters, and get notes that cite the exact excerpt. The companies are fictional.",
    setup: seeded,
    segments: [
      {
        chapter: "Ask about one company",
        say: "Start with a question about one company. How did gross margin and GPU utilisation trend across the year? The scenario scopes it to the ticker H L X, Helix Cloud.",
        cap: "Plain-English question · scoped to <b>ticker HLX</b>",
        act: async (h) => {
          await run(h, "Helix margin story");
          await askQuiet(h, "In three short bullets, how did gross margin and GPU utilisation trend?");
        },
      },
      {
        say: "It's one SQL query. Semantic match on the question, plus a plain filter on the ticker. Meaning and hard metadata, together.",
        cap: "<b>semantic_match</b> AND ticker = 'HLX' — one SQL query",
        act: (h) => showSql(h),
      },
      {
        say: "Back come only Helix excerpts, across all three quarters, ranked by how close they are in meaning. Each one shows the quarter, the speaker, and the part of the call it came from.",
        cap: "Helix excerpts only · quarter, speaker and section on every hit",
        act: (h) => mark(h, firstHit(h)),
      },
      {
        chapter: "A cited research note",
        say: "While we looked at the results, I asked the research assistant for a quick summary. It's grounded only on the excerpts that were just retrieved.",
        cap: "Research assistant · grounded on the retrieved excerpts",
        act: (h) => mark(h, panel(h, "Research assistant"), "start"),
      },
      {
        say: "The model drafts the note from those excerpts, and nothing else. For an analyst, that matters. A figure with no source is a figure you cannot put in a report.",
        cap: "Answer drafted <b>only</b> from the retrieved excerpts",
        act: (h) => answered(h, "Research assistant"),
      },
      {
        say: "Open the sources, and every excerpt the answer was grounded on is listed, so each number can be checked against the call.",
        cap: "Every source listed · <b>check each figure</b> against the call",
        act: (h) => openSources(h),
      },
      {
        chapter: "Slice by quarter instead",
        say: "Change the lens. What did management say about full-year guidance, this time filtered to the third quarter, across every company.",
        cap: "Same question style · filter on <b>quarter = 2026-Q3</b>",
        act: (h) => run(h, "Q3 guidance across names"),
      },
      {
        say: "The filter in the query is now the quarter, not the ticker. The results come from all three companies, all from the same quarter. That's a cross-company comparison in one query.",
        cap: "<b>quarter = '2026-Q3'</b> → every company, one quarter",
        act: async (h) => {
          await showSql(h);
          await h.sleep(3500);
          await mark(h, panel(h, "Transcript excerpts"), "start");
        },
      },
      {
        chapter: "Any sector, same pipeline",
        say: "The same pipeline works for any sector. For the biotech name, ask about the risk to its Phase Three start date, and the relevant excerpts come straight back.",
        cap: "Biotech: risk to the <b>Phase III start date</b>",
        act: async (h) => {
          await run(h, "Biotech timeline risk");
          await mark(h, firstHit(h));
        },
      },
    ],
    end: {
      say: "Earnings research in NebulaDB. Filter by ticker or quarter, match on meaning, and draft notes where every figure points back to the call.",
      title: "Research notes you can source",
      sub: "Ticker and quarter filters plus semantic match in one SQL query, and answers cited to transcript excerpts.",
      stats: [["1", "SQL query"], ["2", "metadata filters"], ["cited", "answers"]],
    },
  },

  /* ------------------------------- claims ------------------------------- */
  {
    slug: "claims-assist",
    title: "Claims Assist",
    topic: "Industry use cases",
    tags: ["insurance", "claims", "first notice of loss", "policy wording", "precedent", "rag", "coverage"],
    summary:
      "A customer's first notice of loss pulls the matching policy clauses and similar settled claims from NebulaDB, then a coverage assistant drafts a cited view for the claims handler.",
    tab: "claims",
    kicker: "Industry use cases · Insurance",
    intro:
      "When a claim comes in, the handler has to find the right policy wording, and remember how similar claims were settled. Here the policy clauses and past claims sit together in NebulaDB. The customer's own words find both, and an assistant drafts a coverage view with citations. The insurer is fictional.",
    setup: seeded,
    segments: [
      {
        chapter: "First notice of loss",
        say: "A home customer reports water coming through the living room ceiling. The plumber says the bath seal has been leaking for a while. That's the claim, in the customer's own words, filtered to the home line of business.",
        cap: "Customer's words · filtered to <b>line = home</b>",
        act: async (h) => {
          await run(h, "Ceiling leak");
          await askQuiet(h, "Is this likely covered, and what is the excess? Three short bullets.");
        },
      },
      {
        say: "One SQL query. Semantic match on the narrative, and a filter on the line of business, so motor and travel wording never get in the way.",
        cap: "<b>semantic_match</b> AND line = 'home'",
        act: (h) => showSql(h),
      },
      {
        say: "Policy wording and settled claims come back in one list. Near the top, a past claim for a leaking shower seal that was only partly paid, and the escape of water clause.",
        cap: "Wording <b>and</b> precedent claims, ranked together",
        act: async (h) => {
          await mark(h, hitById(h, "CLM-2208"));
          await h.sleep(3500);
          await mark(h, hitById(h, "HW-4.1"));
        },
      },
      {
        chapter: "A grounded coverage view",
        say: "While we read the results, I asked the coverage assistant: is this likely covered, and what's the excess?",
        cap: "Coverage assistant · cites clauses and precedent claims",
        act: (h) => mark(h, panel(h, "Coverage assistant"), "start"),
      },
      {
        say: "It answers only from the clauses and claims on screen. The likely coverage position, the clauses behind it, and the excess. The decision still rests with the handler, but the reading is done.",
        cap: "Likely position, clauses and excess — <b>handler decides</b>",
        act: (h) => answered(h, "Coverage assistant"),
      },
      {
        say: "Every source is listed under the answer, so the handler can check the wording before replying to the customer.",
        cap: "Sources listed under the answer",
        act: (h) => openSources(h),
      },
      {
        chapter: "A motor claim",
        say: "Switch to motor. I hit a parked car while dropping off a parcel on Saturday. The filter changes to the motor line.",
        cap: "Motor: a crash <b>while delivering a parcel</b>",
        act: (h) => run(h, "Gig delivery crash"),
      },
      {
        say: "The top match is a past claim from a delivery driver, declined under use of vehicle, and the use of vehicle clause itself is in the list. The customer never said business use, but the meaning is close enough to find it.",
        cap: "A delivery-driver precedent + the <b>use of vehicle</b> clause",
        act: async (h) => {
          await mark(h, hitById(h, "CLM-3150"));
          await h.sleep(4500);
          await mark(h, hitById(h, "MW-5.0"));
        },
      },
      {
        chapter: "Wording only",
        say: "And when the handler only wants the policy wording, one more filter on document type removes the precedent claims.",
        cap: "Add <b>kind = 'wording'</b> → clauses only",
        act: async (h) => {
          await clear(h);
          await setSelect(h, "Document type", "wording");
          await rerun(h);
          await showSql(h);
        },
      },
    ],
    end: {
      say: "Claims Assist on NebulaDB. The customer's words find the clauses and the precedents, and the handler gets a cited coverage view to check.",
      title: "From first notice to coverage view",
      sub: "Policy wording and precedent claims in one bucket, filtered by line of business, with a cited assistant on top.",
      stats: [["1", "SQL query"], ["2", "document types, one search"], ["cited", "coverage view"]],
    },
  },

  /* ---------------------------- field service ---------------------------- */
  {
    slug: "field-service-fix",
    title: "Field Service Fix",
    topic: "Industry use cases",
    tags: ["field service", "technician", "fault codes", "manuals", "heat pump", "maintenance", "rag"],
    summary:
      "A technician describes a fault on site; NebulaDB pulls the manual sections, fault-code entries and past job notes for that model, and the assistant gives a cited step-by-step fix.",
    tab: "fieldservice",
    kicker: "Industry use cases · Field service",
    intro:
      "A technician on site has a fault code, a customer waiting, and a manual they may never have read. Every return visit costs money. Here, manuals, fault codes and notes from past jobs all live in NebulaDB, tagged by equipment model. Describe the fault, and get a fix that cites its sources.",
    setup: seeded,
    segments: [
      {
        chapter: "Describe the fault",
        say: "An AeroHeat 12 heat pump keeps showing E 11. The customer just had new radiators fitted, and the pressure looks fine. The technician types exactly that, filtered to the model on site.",
        cap: "Fault in the technician's words · filtered to <b>AeroHeat 12</b>",
        act: async (h) => {
          await run(h, "E11 after new radiators");
          await askQuiet(h, "What should I check first?");
        },
      },
      {
        say: "One SQL query: semantic match on the description, and a filter on the equipment model. No manuals for the wrong unit.",
        cap: "<b>semantic_match</b> AND model = 'AeroHeat 12'",
        act: (h) => showSql(h),
      },
      {
        chapter: "Manuals, codes and past jobs",
        say: "At the top is a past job note: a recurring E 11 after a radiator upgrade. Someone has seen this before. A little further down is the fault-code entry for E 11 itself.",
        cap: "A <b>past job</b> with the same story, plus the fault-code entry",
        act: async (h) => {
          await mark(h, hitById(h, "JOB-55120"));
          await h.sleep(4000);
          await mark(h, hitById(h, "AH12-E11"));
        },
      },
      {
        chapter: "A step-by-step fix",
        say: "Meanwhile, the technician asked the fix guide what to check first.",
        cap: "Fix guide · grounded on manuals, codes and past jobs",
        act: (h) => mark(h, panel(h, "Fix guide"), "start"),
      },
      {
        say: "It answers only from these documents, starting with the quickest check. What fixed it last time is now the first thing this technician tries.",
        cap: "Quickest check first · <b>learned from a past job</b>",
        act: (h) => answered(h, "Fix guide"),
      },
      {
        say: "The sources are listed under the answer, so the technician can open the manual section before touching anything.",
        cap: "Sources listed under the answer",
        act: (h) => openSources(h),
      },
      {
        chapter: "A different machine",
        say: "A different site, a different machine. A ChillMax 400 chiller trips on A 31, low suction, after the client topped up the system.",
        cap: "ChillMax 400 · <b>A31 low suction</b>",
        act: (h) => run(h, "Chiller low suction"),
      },
      {
        say: "Only chiller documents come back: the A 31 fault code, a past job note, and the F gas leak check requirement. Topping up refrigerant has record-keeping rules, and they surface without anyone asking.",
        cap: "Fault code, past job, and the <b>F-gas leak check</b> rule",
        act: async (h) => {
          await mark(h, panel(h, "Manuals, codes and job notes"), "start");
          await h.sleep(3000);
          await mark(h, hitById(h, "CM400-M8.0"));
        },
      },
    ],
    end: {
      say: "Field service on NebulaDB. The fault in plain words, filtered to the right model, and a cited fix built on what worked last time.",
      title: "Fix it on the first visit",
      sub: "Manuals, fault codes and past job notes in one search, filtered by model, with a cited step-by-step guide.",
      stats: [["1", "SQL query"], ["3", "kinds of source"], ["cited", "steps"]],
    },
  },

  /* ------------------------------ code search ----------------------------- */
  {
    slug: "code-search",
    title: "Code Search",
    topic: "Industry use cases",
    tags: ["code search", "developer", "onboarding", "adr", "migrations", "semantic search", "rag"],
    summary:
      "Ask a plain-English question about a codebase and NebulaDB returns the functions, migrations, config and design records that answer it, with an explainer that cites file paths.",
    tab: "codesearch",
    kicker: "Industry use cases · Engineering",
    intro:
      "New engineers spend weeks learning where things live. Searching for a function name only works if you already know it. Here, code, database migrations, config and architecture decision records are chunked into NebulaDB. Ask the way you'd ask a colleague. The code is from a fictional payments service.",
    setup: seeded,
    segments: [
      {
        chapter: "Ask like a colleague",
        say: "How do we stop a customer being charged twice when they double click pay? Not one word of that is a function name.",
        cap: "A question, <b>not a function name</b>",
        act: async (h) => {
          await run(h, "Duplicate charges");
          await askQuiet(h, "In three short bullets, how do we stop double charges?");
        },
      },
      {
        say: "Under the hood it's one SQL query. A semantic match on the question, over every chunk in the repository.",
        cap: "<b>semantic_match</b> over code, config and ADRs",
        act: (h) => showSql(h),
      },
      {
        say: "Top of the list is the design record on idempotency keys, then the code around it: the ledger, and the checkout hook. Each hit shows the file path and the symbol.",
        cap: "ADR first, then the code · <b>file path + symbol</b> on every hit",
        act: async (h) => {
          await mark(h, firstHit(h));
          await h.sleep(3500);
          await mark(h, panel(h, "Matching code"), "start");
        },
      },
      {
        chapter: "An explanation with file paths",
        say: "Meanwhile, I asked the code explainer to sum it up, in three short bullets.",
        cap: "Code explainer · cites file paths",
        act: (h) => mark(h, panel(h, "Code explainer"), "start"),
      },
      {
        say: "It answers only from the retrieved chunks, and it's told to say so when the code it needs isn't in the results, rather than guess.",
        cap: "Grounded on the retrieved chunks · <b>no guessing</b>",
        act: (h) => answered(h, "Code explainer"),
      },
      {
        say: "The chunks it read are listed below the answer, file by file.",
        cap: "Sources: the chunks it read",
        act: (h) => openSources(h),
      },
      {
        chapter: "Filter by language",
        say: "Filters work here too. What stops a refund exceeding the original payment? Filtered to SQL, only the database migrations are searched.",
        cap: "Filter <b>lang = 'sql'</b> → migrations only",
        act: async (h) => {
          await run(h, "Over-refund guard");
          await showSql(h);
        },
      },
      {
        say: "And the answer is a trigger, the refund total guard, in a migration file. The kind of rule nobody finds until it fires.",
        cap: "The <b>refund_total_guard</b> trigger, in a migration",
        act: (h) => mark(h, firstHit(h)),
      },
      {
        chapter: "Security questions",
        say: "One more. How are incoming webhooks authenticated and protected from replay? The signature check in the webhook handler comes straight to the top.",
        cap: "Webhooks → <b>verify_signature</b>",
        act: async (h) => {
          await run(h, "Webhook security");
          await mark(h, firstHit(h));
        },
      },
    ],
    end: {
      say: "Code search on NebulaDB. Ask in plain English, find the code, the config and the reasons behind them, and get an explanation that names the files.",
      title: "Ask the codebase",
      sub: "Functions, migrations, config and ADRs in one semantic search, with an explainer that cites file paths.",
      stats: [["1", "SQL query"], ["code + ADRs", "one search"], ["file paths", "cited"]],
    },
  },

  /* ------------------------------- property ------------------------------- */
  {
    slug: "property-finder",
    title: "Property Finder",
    topic: "Industry use cases",
    tags: ["property", "real estate", "home search", "price filter", "hybrid search", "estate agents"],
    summary:
      "Describe the home you want in plain English and NebulaDB applies the meaning and hard price, bedroom and area limits in one SQL query, then an adviser compares the shortlist.",
    tab: "property",
    kicker: "Industry use cases · Property",
    intro:
      "Buyers don't think in tick boxes. They say: somewhere quiet, with room for an office, near a station. But they also have a budget that cannot move. Property Finder does both at once. The meaning of the brief, and hard limits on price and bedrooms, in a single query. The listings are invented.",
    setup: async (h) => {
      await seeded(h);
      // The local dev server has no Google Maps key; hide ResultsMap's one-line
      // "Set VITE_GOOGLE_MAPS_API_KEY" hint (the listing data is untouched).
      await h.page.addStyleTag({ content: "main p.mb-3:has(> code){display:none !important}" });
    },
    segments: [
      {
        chapter: "A brief in plain English",
        say: "The buyer wants a proper home office and a short walk to a train station. The budget is up to five hundred thousand pounds, with at least two bedrooms.",
        cap: "Plain-English brief · <b>max £500,000 · min 2 bedrooms</b>",
        act: (h) => run(h, "WFH near station"),
      },
      {
        say: "Here is the whole trick. One SQL query. Semantic match on the brief, and hard filters on price and bedrooms in the same statement. Nothing over budget can ever appear.",
        cap: "<b>semantic_match</b> AND price_gbp ≤ 500000 AND bedrooms ≥ 2",
        act: (h) => showSql(h),
      },
      {
        say: "The listings come back ranked by how well they match the brief, each with its price and energy rating, and all inside the budget.",
        cap: "Ranked by fit to the brief · <b>all within budget</b>",
        act: async (h) => {
          await mark(h, panel(h, "Matching listings"), "start");
          await h.sleep(2500);
          await mark(h, firstHit(h));
        },
      },
      {
        chapter: "Tighten the budget",
        say: "Now the buyer tightens the budget to three hundred thousand. Change one number, and run again.",
        cap: "Max price → <b>£300,000</b>",
        act: async (h) => {
          await clear(h);
          await h.top();
          await setNumber(h, "Max price", 300000);
          await rerun(h);
          await askQuiet(h, "Which two listings best fit the brief, and why? Keep it short.");
        },
      },
      {
        say: "The query changes, and the shortlist shrinks to what they can afford, still ranked by the same brief. A keyword site would make them start again.",
        cap: "Shorter list · <b>same brief</b>, new hard limit",
        act: async (h) => {
          await showSql(h);
          await h.sleep(3000);
          await mark(h, panel(h, "Matching listings"), "start");
        },
      },
      {
        chapter: "Compare the shortlist",
        say: "Meanwhile, the buyer asked the property adviser which two listings fit best.",
        cap: "Property adviser · compares only the shortlist",
        act: (h) => mark(h, panel(h, "Property adviser"), "start"),
      },
      {
        say: "It only uses the shortlisted listings, quoting their prices and features. No made-up homes, and no mortgage advice.",
        cap: "Grounded on the shortlisted listings only",
        act: (h) => answered(h, "Property adviser"),
      },
      {
        chapter: "Area as a filter",
        say: "Area is a filter too. A first-time buyer wants a modern flat near the station in Leeds, under two hundred and fifty thousand. Area, price and meaning, in one query.",
        cap: "<b>area = 'Leeds'</b> AND price_gbp ≤ 250000",
        act: async (h) => {
          await run(h, "First flat, Leeds");
          await showSql(h);
          await h.sleep(3000);
          await mark(h, firstHit(h));
        },
      },
    ],
    end: {
      say: "Property search on NebulaDB. Say what you want in your own words, keep the budget as a hard limit, and compare the shortlist, all from one query.",
      title: "Meaning and budget in one query",
      sub: "A plain-English brief plus hard price, bedroom and area filters in one SQL query.",
      stats: [["1", "SQL query"], ["3", "hard filters"], ["0", "listings over budget"]],
    },
  },

  /* ------------------------------ prior art ------------------------------- */
  {
    slug: "prior-art-search",
    title: "Prior-Art Search",
    topic: "Industry use cases",
    tags: ["patents", "prior art", "novelty", "ip", "legal", "cpc", "semantic search", "no llm"],
    summary:
      "Paste an invention disclosure and NebulaDB returns the nearest patent abstracts, optionally within a CPC class, with a deterministic novelty signal and a reading list. No language model involved.",
    tab: "priorart",
    kicker: "Industry use cases · Patents",
    intro:
      "Before filing a patent, someone has to ask: has this been done? Keyword searches miss patents that describe the same idea in different words. Here, patent abstracts are vectors in NebulaDB. Paste the disclosure, find the nearest prior art, and get a novelty screen. No language model, nothing generated. The patents are invented.",
    setup: seeded,
    segments: [
      {
        chapter: "Paste the disclosure",
        say: "The disclosure: store embeddings of user prompts with model answers, and reuse an answer when a new prompt is close enough. In other words, a semantic cache.",
        cap: "Invention disclosure, in the inventor's words",
        act: (h) => run(h, "LLM response cache"),
      },
      {
        say: "One SQL query, with semantic match on the whole disclosure, returning the eight nearest abstracts.",
        cap: "<b>semantic_match</b> on the disclosure · LIMIT 8",
        act: (h) => showSql(h),
      },
      {
        chapter: "Nearest prior art",
        say: "The nearest patent is about semantic caching of language model responses. Exactly the idea, written by someone else.",
        cap: "Nearest: <b>Semantic caching of language model responses</b>",
        act: (h) => mark(h, firstHit(h)),
      },
      {
        say: "The novelty screen is plain arithmetic on the distance to that nearest patent. It shows the band, the raw similarity, and the references to read first. Here it flags them for review, with the caching patent at the top of the reading list.",
        cap: "Deterministic novelty screen · <b>closest references to read first</b>",
        act: (h) => mark(h, panel(h, "Novelty screen"), "start"),
      },
      {
        chapter: "Narrow by patent class",
        say: "Patent attorneys work by class. Filtered vector search, inside the CPC class for computing, G zero six F.",
        cap: "Filter <b>cpc = 'G06F'</b>",
        act: async (h) => {
          await run(h, "Filtered vector search");
          await showSql(h);
        },
      },
      {
        say: "Only that class is searched, and the closest reference is a patent on pushing SQL filters into vector search.",
        cap: "Within G06F: <b>SQL predicate pushdown into vector search</b>",
        act: (h) => mark(h, firstHit(h)),
      },
      {
        chapter: "Something genuinely new",
        say: "Now something with no close neighbours. A low-cost soil moisture probe that uses LoRa to schedule irrigation for vineyards.",
        cap: "A disclosure with <b>no close neighbours</b>",
        act: (h) => run(h, "Novel: soil sensor"),
      },
      {
        say: "Nothing in the collection is close, and the screen shows a high novelty signal. It's a screening aid to decide what to read first, not a legal opinion, and the panel says so.",
        cap: "<b>High novelty signal</b> · a screening aid, not an opinion",
        act: async (h) => {
          await mark(h, panel(h, "Novelty screen"), "start");
          await h.sleep(2500);
          await mark(h, h.main.getByText(/^(high|medium|low) novelty signal$/i).first());
        },
      },
    ],
    end: {
      say: "Prior-art search on NebulaDB. Nearest patents by meaning, filtered by class, with a novelty screen that's pure arithmetic. No model, nothing made up.",
      title: "Find the patent you'd have missed",
      sub: "Nearest patent abstracts by meaning, optional CPC class and year filters, and a deterministic novelty screen.",
      stats: [["1", "SQL query"], ["0", "LLM calls"], ["CPC", "class filter"]],
    },
  },

  /* --------------------------- voice of customer -------------------------- */
  {
    slug: "voice-of-customer",
    title: "Voice of Customer",
    topic: "Industry use cases",
    tags: ["customer feedback", "reviews", "sentiment", "product analytics", "support tickets", "no llm"],
    summary:
      "Type a theme in plain English and NebulaDB pulls the nearest reviews across app stores, tickets, surveys and social, with sentiment, rating and product mix worked out from them. No language model involved.",
    tab: "voc",
    kicker: "Industry use cases · Customer insight",
    intro:
      "Customer feedback arrives everywhere. App store reviews, support tickets, surveys, social posts. Product teams want to know: how big is this complaint, and which product is it about? Here every review is a vector in NebulaDB. Type a theme, and the nearest reviews become the evidence. No language model involved. The reviews are invented.",
    setup: seeded,
    segments: [
      {
        chapter: "Type a theme",
        say: "The theme: battery drains much faster than it used to. No product filter, so every product and channel is searched.",
        cap: "A theme, in plain English · <b>all products, all channels</b>",
        act: (h) => run(h, "Battery complaints"),
      },
      {
        say: "Again, one SQL query: semantic match on the theme.",
        cap: "<b>semantic_match</b> on the theme",
        act: (h) => showSql(h),
      },
      {
        say: "The nearest reviews come from different products and channels. A watch review, an earbuds review, a social post about the app. The words differ, but they all describe battery drain.",
        cap: "Different products and channels · <b>same complaint</b>",
        act: async (h) => {
          await mark(h, panel(h, "Reviews in this theme"), "start");
          await h.sleep(2000);
          await mark(h, firstHit(h));
        },
      },
      {
        chapter: "The theme in numbers",
        say: "The breakdown is simple counting over the ten nearest reviews. Sentiment split, average rating, which products the theme touches, and the most representative quotes. Every number comes straight from the reviews on the left.",
        cap: "Sentiment, average rating and product mix · <b>counted, not generated</b>",
        act: (h) => mark(h, panel(h, "Theme breakdown"), "start"),
      },
      {
        chapter: "Focus on one product",
        say: "Now focus. The app team asks whether the redesign is hurting. The theme is the new update moved features and made it slower, filtered to the app only.",
        cap: "Filter <b>product = 'Pulse App'</b>",
        act: async (h) => {
          await run(h, "Redesign backlash");
          await showSql(h);
        },
      },
      {
        say: "The breakdown now covers the app alone, with the quotes the team needs to read.",
        cap: "The redesign theme, app only",
        act: (h) => mark(h, panel(h, "Theme breakdown"), "start"),
      },
      {
        chapter: "Support tickets only",
        say: "And for the hardware team, the same idea, filtered to support tickets: hardware faults needing a replacement.",
        cap: "Filter <b>channel = 'support-ticket'</b>",
        act: async (h) => {
          await run(h, "Tickets only");
          await showSql(h);
        },
      },
      {
        say: "Only tickets come back, and the breakdown shows how these customers feel, and which devices are failing.",
        cap: "Tickets only · sentiment and products from the hits",
        act: (h) => mark(h, panel(h, "Theme breakdown"), "start"),
      },
    ],
    end: {
      say: "Voice of customer on NebulaDB. Type a theme, filter by product or channel, and see how big it is, with the quotes to prove it.",
      title: "Hear every channel at once",
      sub: "Nearest reviews by meaning across app stores, tickets, surveys and social, with sentiment and product mix counted from them.",
      stats: [["1", "SQL query"], ["0", "LLM calls"], ["4", "channels"]],
    },
  },
];
