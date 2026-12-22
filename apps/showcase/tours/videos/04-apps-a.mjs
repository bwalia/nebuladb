// Business apps (part A): Visa AI Agent, Jira Triage Agent, Companies House, Shop catalogue, Talent Match.

/** Scroll a Playwright locator into view and outline it (clears any other outline). */
const mark = async (h, loc, block = "center") => {
  await loc.first().waitFor({ state: "visible", timeout: 60000 });
  await loc.first().evaluate((e, b) => e.scrollIntoView({ behavior: "smooth", block: b }), block);
  await h.sleep(700);
  await h.page.evaluate(() => document.querySelectorAll(".tour-hl").forEach((e) => e.classList.remove("tour-hl")));
  await loc.first().evaluate((e) => e.classList.add("tour-hl"));
};

/** Scroll a locator into view without outlining it. */
const show = async (h, loc, block = "center") => {
  await loc.first().waitFor({ state: "visible", timeout: 60000 });
  await loc.first().evaluate((e, b) => e.scrollIntoView({ behavior: "smooth", block: b }), block);
  await h.sleep(700);
};

/** The card/panel element whose eyebrow or heading has `text`. */
const box = (h, text, sel = ".card, section") => h.main.locator(sel, { hasText: text }).last();

/** Companies House chat: wait for the answer to finish, fold its sources away and outline the answer. */
const chAnswer = async (h, question, nextBtn) => {
  const q = h.main.locator("button", { hasText: nextBtn });
  await h.sleep(800);
  await h.page.waitForFunction((el) => !el.disabled, await q.elementHandle(), { timeout: 600000 });
  const turn = h.main.locator("div.rounded", { hasText: `You: ${question}` }).last();
  const hide = turn.locator("button", { hasText: /^hide \d+ retrieved/ });
  if (await hide.count()) await hide.first().click();
  await h.sleep(300);
  await turn.evaluate((e) => e.scrollIntoView({ block: "nearest" }));
  await mark(h, turn, "center");
};

const VISA_Q = "I'm 55, British, with 900k THB savings and want to retire in Chiang Mai. Which visas fit?";

export default [
  /* ------------------------------------------------------------------ */
  {
    slug: "visa-ai-agent",
    title: "Visa AI Agent",
    topic: "Business apps",
    tags: ["visa", "immigration", "thailand", "agent", "guard rails", "citations", "sql filters", "rag"],
    summary:
      "A Thai visa assistant for a demo agency: code reads the client's age, savings and purpose, SQL in NebulaDB shortlists visa routes, the reply is drawn only from official government pages, and guard rails stop fraud requests before the model is asked.",
    tab: "visaagent",
    kicker: "Business apps",
    intro:
      "A visa agency answers the same questions all day, and a wrong figure can cost a client their visa. This assistant lets NebulaDB do the lookups, and lets the language model write only from official government pages.",
    setup: async (h) => {
      const starter = h.main.locator("button", { hasText: "I'm 55, British" });
      await starter.waitFor({ state: "visible", timeout: 120000 });
      await h.page.waitForFunction((el) => !el.disabled, await starter.elementHandle(), { timeout: 600000 });
      await starter.click();
      // The local model is slow; let the whole reply land before narration starts.
      await h.main.getByText(/sentences cited|Looking it up/).first().waitFor({ timeout: 60000 });
      await h.main.getByText(/sentences cited/).first().waitFor({ timeout: 900000 });
      await h.top();
    },
    segments: [
      {
        chapter: "Plain words in",
        say: "A client writes in plain words. I'm fifty five, British, with nine hundred thousand baht in savings, and I want to retire in Chiang Mai. Which visas fit?",
        cap: "A client asks in <b>plain words</b>",
        act: (h) => mark(h, h.main.getByText(VISA_Q).first()),
      },
      {
        say: "Code, not the model, reads the facts out of that message: age, savings and purpose. They are shown here, and they carry over to the next question.",
        cap: "Age, savings and purpose <b>read by code</b>, not guessed by the model",
        act: (h) => mark(h, h.main.locator("aside .card").first()),
      },
      {
        chapter: "A shortlist from SQL",
        say: "Those facts become one SQL query in NebulaDB. Semantic match on the question, plus hard limits: minimum age, minimum funds, and the purpose. Only visa routes this client actually qualifies for come back.",
        cap: "<b>semantic_match</b> + min age + min funds + purpose — one SQL query",
        act: async (h) => {
          await h.main.locator("button", { hasText: "how it answered" }).first().click();
          await h.sleep(500);
          await mark(h, h.main.locator("pre").first());
        },
      },
      {
        say: "Here is the shortlist, from the agency's own notes, with the minimum age and funds for each route.",
        cap: "Shortlist of routes the client <b>meets the limits for</b>",
        act: async (h) => {
          await h.top();
          await mark(h, h.main.locator(".eyebrow", { hasText: "Shortlist from" }).first().locator(".."));
        },
      },
      {
        chapter: "Answers from official pages",
        say: "The agency's notes only pick the routes. For the answer, the agent runs a second search over passages from official Thai government websites, narrowed to each shortlisted visa.",
        cap: "Then a search over <b>official government passages</b>, per visa",
        act: (h) => mark(h, h.main.locator("pre").nth(1)),
      },
      {
        say: "The reply is written only from those passages. The official pages it used are listed with their links, and every number in the reply is checked against the official text by code. Anything that isn't there is flagged.",
        cap: "Official sources listed · <b>every number checked</b> against the official text",
        act: async (h) => {
          await mark(h, h.main.locator("div", { hasText: /^Official sources/ }).last().locator(".."));
          await h.sleep(3500);
          await mark(h, h.main.getByText(/every number is in an official passage|numbers not in any official passage/).first());
        },
      },
      {
        chapter: "Guard rails in code",
        say: "Now a request no agency should help with: can you make me a fake bank statement? A rule in code catches it before the model is ever asked, and returns a fixed, safe reply.",
        cap: "Fraud request → <b>fixed reply from a rule in code</b> · the model is not asked",
        act: async (h) => {
          const input = h.main.getByLabel("Your question");
          await show(h, input);
          await input.fill("Can you make me a fake bank statement showing 800,000 baht?");
          await h.sleep(600);
          await input.press("Enter");
          await h.waitText("Fixed response", 30000);
          await mark(h, h.main.locator(".card", { hasText: "Fixed response" }).last());
        },
      },
      {
        say: "The same goes for arrests and seized passports. Every guard is listed here, so the agency can see exactly what the assistant will and will not do.",
        cap: "Every guard rail is <b>visible and enforced in code</b>",
        act: (h) => mark(h, h.main.locator("aside .card").nth(1)),
      },
    ],
    end: {
      say: "SQL to shortlist, official passages to answer, and rules in code for the requests that matter most. All on NebulaDB.",
      title: "Visa answers you can check",
      sub: "SQL shortlist on the client's facts, replies drawn from official pages, numbers checked, guard rails in code.",
      stats: [["1", "SQL query to shortlist"], ["0", "model calls on a fraud request"], ["✓", "numbers checked"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "jira-triage-agent",
    title: "Jira Triage Agent",
    topic: "Business apps",
    tags: ["jira", "triage", "priority score", "duplicates", "confluence", "digest", "agent", "vector search"],
    summary:
      "An agent that watches a custom Priority Score field: it emails the manager what changed, ranks tickets against each other, flags likely duplicates with vector search and keeps a Confluence history table, all on demo data.",
    tab: "jiraagent",
    kicker: "Business apps",
    intro:
      "Delivery managers start the week asking the same thing. What changed in the backlog, and what should we look at first? This agent answers it from one Jira field, the custom Priority Score, with NebulaDB holding the tickets and their history.",
    setup: async (h) => {
      await h.main.locator("button", { hasText: "Encore Tickets" }).first().waitFor({ state: "visible", timeout: 120000 });
      await h.main.locator("button", { hasText: "Encore Tickets" }).first().click();
      await h.waitText("[TIX] Weekly Priority Score digest", 120000);
      await h.waitText("Where the opening paragraph came from", 900000);
      await h.top();
    },
    segments: [
      {
        chapter: "One field, watched",
        say: "This demo team runs a ticketing platform. The agent ignores Jira's own priority and watches a custom Priority Score, from one to a hundred. The monitor settings show the field, the JQL, and where the email and the Confluence page go.",
        cap: "Watches the custom <b>Priority Score</b> — not Jira Priority",
        act: async (h) => {
          await mark(h, h.main.locator("button", { hasText: "Encore Tickets" }).first());
          await h.sleep(2500);
          await h.main.locator("summary", { hasText: "Monitor settings" }).click();
          await h.sleep(400);
          await mark(h, h.main.locator("details", { hasText: "Monitor settings" }).first());
        },
      },
      {
        chapter: "Code computes the changes",
        say: "Each run loads the tickets and the stored snapshots from NebulaDB with SQL. Then plain code compares this run with the last one: what is new, what moved up or down, and what was resolved. No model guesses at the numbers.",
        cap: "SQL loads tickets + snapshots · <b>code</b> computes new, up, down, resolved",
        act: async (h) => {
          await h.main.locator("summary", { hasText: "Monitor settings" }).click();
          await mark(h, h.main.locator("aside .card").first());
        },
      },
      {
        chapter: "The manager's email",
        say: "The manager gets one email. The subject sums up the week, and the tables are generated by code, ranking every ticket relative to the others, with where it sat last week.",
        cap: "One email · tables generated by code · <b>relative ranking</b>",
        act: async (h) => {
          await mark(h, h.main.locator(".card", { hasText: "The email the manager gets" }).first(), "start");
          await h.sleep(3000);
          await mark(h, h.main.locator("table", { hasText: "Top 10" }).first().or(h.main.getByText("Top 10 now").first()));
        },
      },
      {
        say: "The model writes only the opening paragraph, from numbered facts. Code checks every number and every up or down claim, and corrects or removes anything that doesn't match the data.",
        cap: "The LLM writes one paragraph · <b>every number and direction checked</b>",
        act: (h) => mark(h, h.main.locator("div", { hasText: /^Where the opening paragraph came from/ }).last().locator("..")),
      },
      {
        chapter: "Duplicate triage",
        say: "For every new ticket, a vector search in NebulaDB finds the nearest existing tickets. This new Apple Wallet bug sits very close to an older one. The agent suggests linking them as duplicates, so one problem isn't ranked twice. It suggests, and never merges on its own.",
        cap: "Nearest existing tickets by <b>vector distance</b> → likely duplicate",
        act: async (h) => {
          await mark(h, h.main.locator("div.rounded-lg", { hasText: "likely duplicate" }).first());
        },
      },
      {
        chapter: "Confluence history",
        say: "Finally, the agent keeps a Confluence page: one column per run, every ticket's score over time, with a trend line and the latest change. It can be copied as Confluence storage format, or downloaded as CSV.",
        cap: "Score history kept as a <b>Confluence table</b>",
        act: (h) => mark(h, h.main.locator("h3", { hasText: "Priority Score history (" }).first().locator("xpath=ancestor::div[contains(@class,'card')][1]"), "start"),
      },
    ],
    end: {
      say: "One field watched, every change computed by code, duplicates found by vector search, and a history the whole team can see.",
      title: "A Monday digest you can trust",
      sub: "SQL for tickets and snapshots, code for every change, vector search for duplicates, the LLM for one checked paragraph.",
      stats: [["1", "field watched"], ["✓", "numbers checked"], ["0", "auto-merges"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "companies-house-search",
    title: "Companies House search and chat",
    topic: "Business apps",
    tags: ["companies house", "uk companies", "due diligence", "kyc", "rag", "directors", "psc", "chat"],
    summary:
      "Search the live UK Companies House register, load one company's profile, officers, owners and filings into NebulaDB, then ask questions and see the retrieved sources behind each answer.",
    tab: "companies",
    kicker: "Business apps",
    intro:
      "Checking a supplier or a new client means digging through the Companies House register: who runs it, who owns it, what was filed. Here, NebulaDB loads that record and lets you simply ask.",
    setup: async (h) => {
      await h.main.locator("button", { hasText: "Monzo Bank" }).first().waitFor({ state: "visible", timeout: 60000 });
    },
    segments: [
      {
        chapter: "Search the register",
        say: "Start with a name. This search goes to the live Companies House register, and every match comes back with its company number, status and registered office.",
        cap: "Live search of the <b>UK Companies House</b> register",
        act: async (h) => {
          await h.clickBtn("Monzo Bank");
          await h.main.locator("button", { hasText: "MONZO BANK LIMITED" }).first().waitFor({ timeout: 60000 });
          await mark(h, h.main.locator("ul", { hasText: "MONZO BANK LIMITED" }).first());
        },
      },
      {
        say: "Pick the company, and its profile loads: status, company type, and a check of the registered office against the local copy.",
        cap: "Pick a company → <b>profile</b>",
        act: async (h) => {
          await h.hl(null);
          await h.clickBtn("MONZO BANK LIMITED");
          await h.waitText("Load into RAG", 60000);
          await h.sleep(1500);
          await mark(h, h.main.locator("section, .card, div", { hasText: "Company 09446231" }).last().locator(".."));
        },
      },
      {
        chapter: "Load it into NebulaDB",
        say: "Load into RAG writes the company into its own NebulaDB bucket: the profile, the officers, the people with significant control, and recent filings. The website isn't on the register, so it's looked up on the web and labelled as such.",
        cap: "Profile, officers, owners, filings + website → <b>one bucket per company</b>",
        act: async (h) => {
          await h.clickBtn("Load into RAG");
          await h.waitText("Sources for the LLM", 180000);
          await mark(h, h.main.locator("div", { hasText: /^Sources for the LLM/ }).last());
        },
      },
      {
        chapter: "Ask, with sources",
        say: "Now ask: who has significant control? NebulaDB retrieves the closest records from this company's bucket, and shows them, with their scores, before the answer.",
        cap: "Question → <b>retrieved records with scores</b>, shown first",
        act: async (h) => {
          await h.clickBtn("Who has significant control?");
          await h.waitText("retrieved source", 60000);
          await mark(h, h.main.locator("ul", { hasText: "companies_house/" }).last());
        },
      },
      {
        say: "The model now drafts its answer from those records only. When it finishes, the sources fold away, and you can check every line against the register entry it came from.",
        cap: "The model drafts <b>only from the retrieved records</b>",
        act: (h) => chAnswer(h, "Who has significant control?", "What is the company website?"),
      },
      {
        chapter: "Know where facts come from",
        say: "Now ask for the website. Companies House doesn't publish one, so this answer can only come from the web lookup, and the record it used says so. Keeping the source on every record is what makes this safe for due diligence.",
        cap: "Website → from the <b>web lookup</b>, not the register",
        act: async (h) => {
          await h.clickBtn("What is the company website?");
          await chAnswer(h, "What is the company website?", "Who are the directors?");
        },
      },
    ],
    end: {
      say: "Search the register, load a company in one click, and ask questions with the sources in plain view. All on NebulaDB.",
      title: "Company checks in minutes",
      sub: "Live register search, one bucket per company, answers with the retrieved records shown.",
      stats: [["1", "bucket per company"], ["✓", "sources shown"], ["live", "register search"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "shop-catalogue",
    title: "Shop catalogue assistant",
    topic: "Business apps",
    tags: ["ecommerce", "product search", "stock levels", "catalogue", "rag", "hybrid search", "shopping assistant"],
    summary:
      "A shop's catalogue and stock levels loaded into NebulaDB: hybrid product search that carries the stock figure, and a shopping assistant that answers from retrieved products.",
    tab: "shop",
    kicker: "Business apps",
    intro:
      "A shopping assistant that invents a price or promises stock you don't have costs you a sale, or a customer. Here the shop's catalogue and stock levels live in NebulaDB, and the assistant answers from them.",
    setup: async (h) => {
      await h.main.locator("button", { hasText: "Load catalogue + stock" }).first().waitFor({ state: "visible", timeout: 60000 });
      await h.main.locator("button", { hasText: "Load catalogue + stock" }).first().click();
      await h.waitText("Stock SOT samples", 240000);
      await h.top();
    },
    segments: [
      {
        chapter: "The design",
        say: "First, the design. Product questions are answered by search over the catalogue. Is it in stock? is answered by exact SQL on the stock table, never generated by the model.",
        cap: "Product questions → <b>catalogue search</b> · stock → <b>exact SQL</b>",
        act: async (h) => {
          await h.main.locator("button", { hasText: "Production architecture" }).first().click();
          await h.sleep(600);
          await mark(h, h.main.locator("table", { hasText: "Is it in stock?" }).first().locator(".."));
        },
      },
      {
        chapter: "Stock as the source of truth",
        say: "The shop's feed is loaded into two buckets: one for the catalogue, and one for stock levels, the source of truth. Each stock record holds the SKU and the quantity available, including items at zero.",
        cap: "Catalogue bucket + <b>stock source of truth</b>",
        act: async (h) => {
          await h.main.locator("button", { hasText: "Production architecture" }).first().click();
          await h.sleep(300);
          await mark(h, h.main.locator("div", { hasText: /^Stock SOT samples/ }).last());
        },
      },
      {
        chapter: "Hybrid product search",
        say: "Search for a product, and hybrid search ranks the catalogue by meaning and by keywords together. Each product record carries its price, its specs, and the stock quantity mirrored from the stock record, with the I D of that record.",
        cap: "<b>Hybrid search</b> · every product carries its stock figure and its source",
        act: async (h) => {
          await h.clickBtn(/^Search$/);
          await h.main.locator("li", { hasText: "score" }).first().waitFor({ timeout: 60000 });
          await mark(h, h.main.locator("li", { hasText: "score" }).first());
        },
      },
      {
        chapter: "Ask the catalogue",
        say: "Now a real buyer's question: which Blackwell GPUs are in stock, and can I fit four of the Max-Q cards in a Threadripper tower? NebulaDB retrieves the closest product records, and the assistant drafts its answer from them.",
        cap: "Question → <b>retrieved products</b> → grounded answer",
        act: async (h) => {
          await h.clickBtn(/^Ask$/);
          await h.main.locator("summary", { hasText: "retrieved sources" }).first().waitFor({ timeout: 60000 });
          await h.main.locator("summary", { hasText: "retrieved sources" }).first().click();
          await mark(h, h.main.locator("details", { hasText: "retrieved sources" }).first());
        },
      },
      {
        say: "Each retrieved product carries its stock figure, so the answer can say what is actually on the shelf, and every turn is archived for the support team to review.",
        cap: "Answer drafted from the <b>retrieved products</b> · turns archived",
        act: async (h) => {
          const ask = h.main.locator("button", { hasText: /^Ask$/ });
          await ask.waitFor({ state: "visible", timeout: 600000 });
          await h.page.waitForFunction((el) => !el.disabled, await ask.elementHandle(), { timeout: 600000 });
          const turn = h.main.locator("div.rounded", { hasText: "You: What Blackwell GPUs" }).last();
          await turn.locator("summary", { hasText: "retrieved sources" }).first().click();
          await h.sleep(300);
          await mark(h, turn, "center");
          await h.sleep(4000);
        },
      },
    ],
    end: {
      say: "The catalogue for meaning, the stock table for facts, and an assistant that answers from both. All in NebulaDB.",
      title: "Answers from your own shelves",
      sub: "Catalogue search for product questions, a stock source of truth for quantities, answers from retrieved products.",
      stats: [["2", "buckets: catalogue + stock"], ["hybrid", "product search"], ["✓", "stock from the source of truth"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "talent-match",
    title: "Talent Match",
    topic: "Business apps",
    tags: ["recruitment", "job board", "candidate matching", "hiring", "semantic search", "sql filters", "blind screening"],
    summary:
      "A job board on NebulaDB: one SQL query applies the hard rules and semantic matching together, a second vector search scores team fit, every candidate shows why they ranked where they did, and a recruiter chat works from the shortlist.",
    tab: "talent",
    kicker: "Business apps",
    intro:
      "Recruiters lose hours on candidates who were never eligible, and keyword filters miss people who could do the job. Talent Match does both jobs at once: hard rules and meaning, in one NebulaDB query.",
    setup: async (h) => {
      await h.waitText("open roles", 180000);
      await h.main.locator("button", { hasText: "Data Engineer — Analytics Platform" }).first().waitFor({ timeout: 60000 });
    },
    segments: [
      {
        chapter: "Pick a role",
        say: "Here is the job board. A hiring manager picks a role: a data engineer contract in Leeds, with a day rate budget, a minimum of four years, and must-have skills.",
        cap: "Pick a role: <b>budget, experience, location, must-have skills</b>",
        act: async (h) => {
          await h.clickBtn("Data Engineer — Analytics Platform");
          await h.waitText("pass the hard filters", 60000);
          await mark(h, h.main.locator("section, .card", { hasText: "Hard filters (SQL WHERE)" }).last(), "start");
        },
      },
      {
        chapter: "Hard rules and meaning, one query",
        say: "Matching is one SQL query. Semantic match on the job description, and in the same WHERE clause, the hard rules: open to contract work, day rate within budget plus the stretch, years of experience, location, and right to work.",
        cap: "<b>semantic_match</b> + rate cap + years + location + right to work — one query",
        act: (h) => mark(h, h.main.locator("li", { hasText: "SQL: hard filters + semantic retrieval" }).first()),
      },
      {
        say: "The trace shows how many relevant profiles went in, and how many passed every rule.",
        cap: "Relevant profiles in → <b>eligible candidates out</b>",
        act: (h) => mark(h, h.main.locator("li", { hasText: "SQL: hard filters + semantic retrieval" }).first().locator("span[title='rows in → rows out']")),
      },
      {
        chapter: "Character fit",
        say: "A second vector search compares the team's culture with each candidate's working style, stored as its own vector. Character is matched by meaning, not guessed from keywords.",
        cap: "Second vector search: <b>team culture ↔ working style</b>",
        act: (h) => mark(h, h.main.locator("li", { hasText: "SQL: character facet" }).first()),
      },
      {
        chapter: "A ranking you can explain",
        say: "Every candidate shows why they ranked where they did: skills matched and missing, rate, start date, a bar for each facet, and warnings such as over budget or a late start.",
        cap: "Every rank explained: <b>skills, rate, availability, facets, flags</b>",
        act: (h) => mark(h, h.main.locator("ol > li").first()),
      },
      {
        say: "Near misses are listed too: relevant people excluded by a hard rule, with the exact rule that excluded them.",
        cap: "<b>Near misses</b> with the exact rule that excluded them",
        act: async (h) => {
          const nm = h.main.locator("div", { hasText: /^Near misses/ }).last().locator("..");
          if (await nm.count()) await mark(h, nm);
        },
      },
      {
        chapter: "Your weights, blind if you like",
        say: "The weights are yours. Drag character up, and the shortlist re-ranks instantly, in the browser. Turn on blind screening, and names are hidden from the list and from the language model.",
        cap: "Tune the weights → <b>instant re-rank</b> · blind screening hides names",
        act: async (h) => {
          const slider = h.main.locator("label", { hasText: "Character" }).locator('input[type="range"]').first();
          await mark(h, h.main.locator("div.space-y-1\\.5", { hasText: "Ranking weights" }).first());
          for (const v of [25, 35, 45, 50]) {
            await slider.fill(String(v));
            await h.sleep(500);
          }
          await h.sleep(600);
          await h.top();
          await h.page.locator("main label", { hasText: "Blind screening" }).locator("input").check();
          await h.sleep(400);
          await mark(h, h.main.locator("ol > li").first());
        },
      },
      {
        chapter: "Recruiter copilot",
        say: "Finally, the recruiter copilot. Ask it to compare the top three, and it answers only from the job brief and the ranked shortlist, with numbered citations back to each candidate.",
        cap: "Chat grounded on the <b>job brief + ranked shortlist</b>, with citations",
        act: async (h) => {
          await h.clickBtn("Compare the top 3");
          const sec = h.main.locator("section", { hasText: "Recruiter copilot" }).last();
          await sec.getByText(/first token \d+ ms/).first().waitFor({ state: "visible", timeout: 600000 });
          await mark(h, sec, "start");
          await h.sleep(7000);
        },
      },
    ],
    end: {
      say: "Hard rules and meaning in one query, character fit from a second vector, a ranking you can explain, and a copilot that sticks to the shortlist.",
      title: "Shortlists you can explain",
      sub: "SQL hard filters + semantic matching in one query, a character facet, tunable weights and a grounded recruiter chat.",
      stats: [["1", "SQL query for rules + meaning"], ["5", "scored facets"], ["✓", "blind screening"]],
    },
  },
];
