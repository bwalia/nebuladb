// Applied vector-search use cases (entity resolution, lookalikes, fraud,
// recommendations) and two industry RAG demos (clinical, compliance).

/** Wait for the tab's own seed chip ("15 accounts ready." / "Seeded 12 SKUs."). */
const seeded = (h) =>
  h.page.waitForFunction(() => /ready\.|Seeded \d+/.test(document.querySelector("main")?.innerText ?? ""), null, {
    timeout: 120000,
  });

/** Click a button, then wait for its "…ing…" spinner to clear. */
const press = async (h, text) => {
  await h.clickBtn(text);
  await h.waitIdle();
};

const check = async (h, label, on = true) => {
  const box = h.page.locator(`main label:has-text("${label}") input[type="checkbox"]`).first();
  await box.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
  await h.sleep(500);
  if (on) await box.check();
  else await box.uncheck();
  await h.sleep(500);
};

const choose = async (h, label, value) => {
  const sel = h.page.locator(`main label:has-text("${label}") select`).first();
  await sel.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
  await h.sleep(500);
  await sel.selectOption(value);
  await h.sleep(700);
};

/** Outline the panel (<section>) whose heading is `title`, without scrolling. */
const outline = (h, title) =>
  h.page.evaluate((t) => {
    document.querySelectorAll(".tour-hl").forEach((e) => e.classList.remove("tour-hl"));
    const s = [...document.querySelectorAll("main section")].find((e) => e.querySelector("h3")?.textContent.trim() === t);
    s?.classList.add("tour-hl");
  }, title);

/** Outline the <li> result row that contains `text`. */
const row = (h, text) => h.hlText(text, "li");

/** Grounded chat: type a question, send it, wait for the stream to finish. */
const ask = async (h, q) => {
  const box = h.page.locator('input[aria-label="Chat message"]').first();
  await box.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
  await h.sleep(500);
  await box.fill(q);
  await h.sleep(900);
  await box.press("Enter");
  await h.sleep(1500);
  await h.page.waitForFunction(
    () => ![...document.querySelectorAll("main button")].some((b) => b.textContent.trim() === "Stop"),
    null,
    { timeout: 150000 }
  );
};

/** UseCaseDemo: pick a scenario chip, then Run. */
const scenario = async (h, label) => {
  await h.top();
  await h.clickBtn(label);
  await h.sleep(500);
  await h.clickBtn(/^Run$/);
  await h.waitIdle();
};

export default [
  /* ------------------------------------------------------------------ */
  {
    slug: "entity-resolution",
    title: "Entity Resolution for CRM",
    topic: "Vector search",
    tags: ["entity resolution", "dedupe", "crm", "duplicate accounts", "master data", "semantic match", "data quality"],
    summary:
      "Find duplicate CRM accounts by meaning, not exact spelling: one semantic query returns the nearest records, and simple rules label each one merge, review or distinct.",
    tab: "entity",
    kicker: "Vector search · CRM",
    intro:
      "Every CRM collects duplicates. Ledgerly Limited, Ledgerlee Accounting, a US entity with almost the same name. Exact matching misses them, so pipeline gets double counted and two reps chase the same buyer. Here NebulaDB finds them by meaning.",
    setup: seeded,
    segments: [
      {
        chapter: "Search with the whole record",
        say: "Start with a suspect record: Ledgerly Limited, a UK invoicing software customer. We search the CRM with the whole account, name, domain, industry and description, and ask for its nearest neighbours.",
        cap: "Seed account → <b>nearest neighbours</b> in the CRM",
        act: (h) => press(h, "Find duplicates"),
      },
      {
        say: "It is one SQL query. Semantic match on the account text, minus the record itself. There is no language model anywhere in this demo.",
        cap: "<b>semantic_match</b> on the account text · no LLM",
        act: async (h) => {
          await h.scrollToText("semantic_match");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        chapter: "Merge, review or distinct",
        say: "Each candidate gets a similarity score and a label. Ledgerlee Accounting is close in meaning, same industry, same country, so it is flagged as a merge.",
        cap: "High similarity + same industry + same country → <b>merge</b>",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Candidates", "start");
          await row(h, "Ledgerlee Accounting");
        },
      },
      {
        say: "Ledgerly Solutions, the American entity, scores just as high, but it sits in another country. So it goes to review: a person checks the company number before anything is merged.",
        cap: "Similar, but a different country → <b>review</b> by a person",
        act: (h) => row(h, "Ledgerly Solutions Inc"),
      },
      {
        say: "And the rules are only a first pass. BrightBooks is a different firm in the same market, yet it is flagged too. That is why merges go to a data steward's queue, never straight into the CRM.",
        cap: "A shortlist for a data steward — <b>not</b> an automatic merge",
        act: (h) => row(h, "BrightBooks Cloud"),
      },
      {
        chapter: "Hard filters in the same query",
        say: "Filters sit in the same query. Tick same country only, and search again. The query gains one line: country equals GB.",
        cap: "Same country only → <b>AND country = 'GB'</b>",
        act: async (h) => {
          await h.hl(null);
          await check(h, "Same country only");
          await press(h, "Find duplicates");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        say: "The filter runs before ranking, so the US entity never reaches the list. Only UK candidates remain, and Ledgerlee is still at the top.",
        cap: "Only <b>GB</b> candidates · the US entity is filtered out",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Candidates", "start");
          await row(h, "Ledgerlee Accounting");
        },
      },
      {
        chapter: "Councils and public bodies",
        say: "Try a public sector record. City of Riverside, a council customer. Its nearest neighbour is Riverside Borough Council, the same buyer under another name, and it stands well clear of everything else.",
        cap: "City of Riverside ↔ <b>Riverside Borough Council</b>",
        act: async (h) => {
          await h.hl(null);
          await check(h, "Same country only", false);
          await h.clickBtn("Same council");
          await h.sleep(400);
          await press(h, "Find duplicates");
          await h.scrollToText("Candidates", "start");
          await row(h, "Riverside Borough Council");
        },
      },
    ],
    end: {
      say: "Duplicate accounts found by meaning, filtered with plain SQL, and labelled for a person to approve. Cleaner pipeline numbers, and one owner per customer.",
      title: "One customer, one record",
      sub: "Semantic neighbours, SQL filters, and merge / review / distinct labels for a data steward.",
      stats: [["1", "SQL query"], ["0", "LLM calls"], ["3", "labels: merge · review · distinct"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "lookalike-accounts",
    title: "Lookalike Accounts",
    topic: "Vector search",
    tags: ["lookalike", "icp", "prospecting", "sales", "go to market", "account based marketing", "similar companies"],
    summary:
      "Pick a won customer and get a ranked shortlist of prospects that look like it, using one semantic query with stage and industry filters.",
    tab: "lookalike",
    kicker: "Vector search · Go to market",
    intro:
      "Your best next customers look like the ones you have already won. Lookalike search takes a won account, your ideal customer profile, and finds the prospects in your CRM that read most like it. No scoring spreadsheet, just NebulaDB.",
    setup: seeded,
    segments: [
      {
        chapter: "Start from a won customer",
        say: "Pick a customer we have already won: Ledgerly, invoicing software for accountants. Its whole CRM record becomes the search.",
        cap: "ICP = a <b>won customer</b>'s full CRM record",
        act: async (h) => {
          await h.hlText("Ledgerly Ltd (ledgerly.example)", "p");
          await h.sleep(1500);
        },
      },
      {
        say: "Find lookalikes runs one query. Semantic match on the record, then plain filters: only prospects, not customers, and the same industry as the customer, software as a service.",
        cap: "<b>semantic_match</b> + <b>stage = 'prospect'</b> + <b>industry = 'saas'</b>",
        act: async (h) => {
          await h.hl(null);
          await press(h, "Find lookalikes");
          await h.scrollToText("semantic_match");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        chapter: "A ranked shortlist",
        say: "The shortlist comes back ranked. Each row shows industry, country, headcount and revenue, so a rep can see why it fits. The fit score is relative to the others in this list, best first.",
        cap: "Prospects ranked by similarity · <b>fit</b> is relative within the list",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Prospect shortlist", "start");
          await outline(h, "Prospect shortlist");
        },
      },
      {
        chapter: "Lock a different industry",
        say: "Marketing wants a fintech campaign. Lock the industry to fintech and run it again. The query changes one line, and the shortlist becomes the payments start-up that reads most like our customer.",
        cap: "Industry lock → <b>AND industry = 'fintech'</b>",
        act: async (h) => {
          await h.hl(null);
          await h.top();
          await choose(h, "Industry lock", "fintech");
          await press(h, "Find lookalikes");
          await h.scrollToText("industry = 'fintech'");
          await h.hlText("semantic_match", "pre");
          await h.sleep(1500);
          await h.hl(null);
          await h.scrollToText("Prospect shortlist", "start");
          await row(h, "NestPay Markets");
        },
      },
      {
        chapter: "Another profile",
        say: "Now a manufacturing customer: NorthGrid, a telecoms equipment maker. Its closest prospect is GridNorth Components, an industrial sensor firm in Germany. A ready-made target for a European expansion play.",
        cap: "NorthGrid (customer) → <b>GridNorth Components</b> (prospect, DE)",
        act: async (h) => {
          await h.hl(null);
          await h.top();
          await choose(h, "Industry lock", "");
          await choose(h, "ICP (customer)", "ACC-130");
          await press(h, "Find lookalikes");
          await h.scrollToText("Prospect shortlist", "start");
          await row(h, "GridNorth Components");
        },
      },
    ],
    end: {
      say: "Lookalike prospecting straight from your CRM: describe nothing, just point at a customer you won, and let one query rank the rest.",
      title: "Find more customers like your best ones",
      sub: "A won account as the query, stage and industry as SQL filters, a ranked prospect list as the answer.",
      stats: [["1", "SQL query"], ["0", "LLM calls"], ["2", "hard filters"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "fraud-neighbours",
    title: "Fraud Neighbours",
    topic: "Vector search",
    tags: ["fraud", "transaction monitoring", "risk scoring", "nearest neighbours", "payments", "card not present", "explainable"],
    summary:
      "Score a fraud alert by finding the most similar labelled transactions and letting them vote, weighted by similarity, with no language model involved.",
    tab: "fraud",
    kicker: "Vector search · Payments risk",
    intro:
      "A fraud analyst's first question about any alert is: have we seen this before? Here NebulaDB answers it. It finds the past transactions that look most like the alert, and lets their fraud and legit labels vote. Fast, explainable, and no language model.",
    setup: seeded,
    segments: [
      {
        chapter: "An alert comes in",
        say: "An alert: seventeen hundred and sixty pounds of electronics, card not present, shipping to a freight forwarder, on an account that is three hours old.",
        cap: "Alert: CNP electronics → freight forwarder, account age 3 hours",
        act: async (h) => {
          await h.hlText("freight forwarder", "p");
          await h.sleep(1200);
        },
      },
      {
        say: "Score alert sends one query: semantic match on the alert text, against a bucket of transactions your team has already labelled.",
        cap: "<b>semantic_match</b> against labelled history",
        act: async (h) => {
          await h.hl(null);
          await press(h, "Score alert");
          await h.scrollToText("semantic_match");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        chapter: "The neighbours vote",
        say: "The nearest neighbours are past card-not-present electronics frauds, each with its similarity. The top eight vote, weighted by similarity squared, so close matches count most.",
        cap: "Nearest labelled transactions · vote = <b>Σ similarity²</b> over the top 8",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Nearest labelled history", "start");
          await outline(h, "Nearest labelled history");
        },
      },
      {
        say: "Across all channels the neighbourhood is mixed: mostly fraud, some cases still under review, a little legit. Not enough for a firm call, so the verdict is review.",
        cap: "Mixed neighbourhood → <b>review</b>",
        act: (h) => outline(h, "Risk vote"),
      },
      {
        chapter: "Filter the history",
        say: "An analyst knows this was an online purchase. Tick card-not-present only, and score it again. The query gains a channel filter.",
        cap: "<b>AND channel = 'card-not-present'</b>",
        act: async (h) => {
          await h.hl(null);
          await check(h, "CNP channel only");
          await press(h, "Score alert");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        say: "In-store transactions drop out of the neighbourhood, and the fraud share rises past the bar. The verdict flips to fraud.",
        cap: "Card-not-present history only → verdict <b>fraud</b>",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Risk vote", "start");
          await outline(h, "Risk vote");
        },
      },
      {
        chapter: "A familiar trip",
        say: "Compare a different alert: an airline ticket at Heathrow, paid by chip and PIN, on a device the customer has used before. Score it against all channels.",
        cap: "Alert: airline purchase at LHR · chip & PIN · known device",
        act: async (h) => {
          await h.hl(null);
          await check(h, "CNP channel only", false);
          await h.clickBtn("Travel-sized");
          await h.sleep(300);
          await press(h, "Score alert");
          await h.scrollToText("Risk vote", "start");
        },
      },
      {
        say: "Now the nearest neighbour is a legitimate card-present purchase, and legit outweighs fraud. Still not decisive, so a person takes a quick look.",
        cap: "Nearest is <b>legit</b> · leans legit, sent to <b>review</b>",
        act: (h) => outline(h, "Risk vote"),
      },
    ],
    end: {
      say: "Every verdict comes with the past cases behind it, so analysts can see why. One query, a transparent vote, and no model to explain to the regulator.",
      title: "Have we seen this before?",
      sub: "Nearest labelled transactions, a similarity-weighted vote, and the evidence on screen.",
      stats: [["1", "SQL query"], ["0", "LLM calls"], ["top 8", "neighbours vote"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "recommendations",
    title: "Basket Recommendations",
    topic: "Vector search",
    tags: ["recommendations", "ecommerce", "cross-sell", "basket", "product search", "price filter", "in stock"],
    summary:
      "Turn a shopping basket into a query and get in-stock products that go with it, under a price cap and category filter, from one SQL query.",
    tab: "recommend",
    kicker: "Vector search · Commerce",
    intro:
      "Good recommendations are what goes with this basket, that you can actually ship, at a price that makes sense. NebulaDB does all three in one query: meaning from the basket, stock and price from plain filters.",
    setup: seeded,
    segments: [
      {
        chapter: "The basket is the query",
        say: "Here is a basket for a local AI workstation: a professional graphics card and a Threadripper processor. Both product descriptions become one search.",
        cap: "Basket: <b>RTX PRO 6000</b> + <b>Threadripper PRO 7995WX</b>",
        act: async (h) => {
          await h.hlText("SKU-GPU-60", "ul");
          await h.sleep(1500);
        },
      },
      {
        say: "Recommend runs one query. Semantic match on the basket, price at most eight thousand pounds, and stock above zero, so nothing we cannot ship is ever suggested.",
        cap: "<b>semantic_match</b> + <b>price_gbp &lt;= 8000</b> + <b>stock &gt; 0</b>",
        act: async (h) => {
          await h.hl(null);
          await press(h, "Recommend");
          await h.scrollToText("semantic_match");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        chapter: "What goes with it",
        say: "The basket items themselves are removed, and the rest are ranked. A second graphics card, and a tower case built for Threadripper boards, sit near the top. Each row shows price and stock.",
        cap: "Ranked complements · price and stock on every row",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Recommended next", "start");
          await row(h, "TR PRO Tower Quiet");
        },
      },
      {
        chapter: "Tighten the budget",
        say: "Merchandising wants add-ons, not big-ticket items. Set the price cap to one thousand pounds. The query changes one number, and the expensive cards disappear.",
        cap: "Max £1,000 → <b>price_gbp &lt;= 1000</b>",
        act: async (h) => {
          await h.hl(null);
          await h.top();
          const max = h.page.locator('main label:has-text("Max £") input').first();
          await max.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await h.sleep(400);
          await max.click();
          await max.press("ControlOrMeta+a");
          await max.pressSequentially("1000", { delay: 90 });
          await h.sleep(400);
          await press(h, "Recommend");
          await h.scrollToText("price_gbp <= 1000");
          await h.hlText("semantic_match", "pre");
          await h.sleep(1500);
          await h.hl(null);
          await h.scrollToText("Recommended next", "start");
        },
      },
      {
        chapter: "Pick a category",
        say: "Or ask for one aisle. Choose chassis, and recommend again. The query gains category equals chassis.",
        cap: "Category → <b>AND category = 'chassis'</b>",
        act: async (h) => {
          await choose(h, "Category", "chassis");
          await press(h, "Recommend");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        say: "The tower case built for Threadripper boards ranks first, ahead of a general mid-tower. It understood the basket, not just the word case.",
        cap: "<b>TR PRO Tower</b> ranks first for a Threadripper basket",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Recommended next", "start");
          await row(h, "TR PRO Tower Quiet");
        },
      },
    ],
    end: {
      say: "Recommendations that understand the basket, respect stock and price, and need no separate ranking service. One query in NebulaDB.",
      title: "What goes with this basket?",
      sub: "Basket meaning, plus price, stock and category as SQL filters, in one query.",
      stats: [["1", "SQL query"], ["0", "LLM calls"], ["3", "SQL filters"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "clinical-guidelines",
    title: "Clinical Guidelines Assistant",
    topic: "Industry use cases",
    tags: ["healthcare", "clinical guidelines", "rag", "nhs", "citations", "decision support", "pathways"],
    summary:
      "Ask a bedside question in plain words, retrieve the hospital's own pathway sections, filter by specialty, and get an answer that cites them.",
    tab: "clinical",
    kicker: "Industry use cases · Healthcare",
    intro:
      "On a night shift, nobody has time to scroll through a fifty-page pathway. Here a nurse asks a question in plain words. NebulaDB finds the trust's own guideline sections, and the assistant answers only from them, with citations. These pathways are illustrative, not clinical advice.",
    setup: seeded,
    segments: [
      {
        chapter: "Ask at the bedside",
        say: "A patient with suspected urinary sepsis and low blood pressure. What must happen in the first hour? Choose the scenario and run it.",
        cap: "Bedside question → <b>trust pathways</b>",
        act: (h) => scenario(h, "Sepsis first hour"),
      },
      {
        say: "Retrieval is one SQL query: semantic match on the question against the trust's guideline bucket. The pipeline trace shows the rows returned and the time taken.",
        cap: "<b>semantic_match</b> over the trust's guidelines · rows and time in the trace",
        act: async (h) => {
          await h.scrollToText("semantic_match");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        say: "The sepsis first-hour bundle comes out on top, well clear of everything else, even though the question never used the word bundle.",
        cap: "Top match: <b>Suspected sepsis: first-hour bundle</b>",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Matched pathway sections", "start");
          await row(h, "Suspected sepsis: first-hour bundle");
        },
      },
      {
        chapter: "A cited answer",
        say: "Now ask the pathway assistant. It may only read the sections retrieved here. It lists the first-hour actions from the matching pathway, with citation chips that point back to the sections it read.",
        cap: "Answer grounded <b>only</b> on the retrieved pathways, with citations",
        act: async (h) => {
          await h.hl(null);
          await ask(h, "Suspected urinary sepsis with low blood pressure — what must happen in the first hour?");
          await h.scrollToText("Pathway assistant", "start");
          await outline(h, "Pathway assistant");
        },
      },
      {
        say: "Open the sources, and every pathway the answer was allowed to use is listed. Nothing comes from the open internet.",
        cap: "Sources: the exact pathway sections behind the answer",
        act: async (h) => {
          await h.hl(null);
          await h.click('main button:has-text("sources")');
          await h.sleep(800);
          await outline(h, "Pathway assistant");
        },
      },
      {
        chapter: "Filter by specialty",
        say: "Specialty is a plain filter. Take a COPD patient's oxygen question, limited to respiratory. The query gains one line: specialty equals respiratory.",
        cap: "<b>AND specialty = 'respiratory'</b>",
        act: async (h) => {
          await h.hl(null);
          await scenario(h, "COPD oxygen target");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        say: "Only the respiratory pathways come back, with oxygen prescribing and target saturations first. Nothing from cardiology or paediatrics can leak into the answer.",
        cap: "Respiratory pathways only · <b>oxygen targets</b> first",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Matched pathway sections", "start");
          await row(h, "Oxygen prescribing and target saturations");
        },
      },
    ],
    end: {
      say: "Your own pathways, found by meaning, filtered by specialty, and answered with citations a clinician can check in seconds.",
      title: "The right pathway, in seconds",
      sub: "Semantic retrieval over the trust's guidelines, a specialty filter, and cited answers.",
      stats: [["1", "SQL query to retrieve"], ["[n]", "cited answers"], ["only", "the trust's own pathways"]],
    },
  },

  /* ------------------------------------------------------------------ */
  {
    slug: "compliance-mapper",
    title: "Compliance Mapper",
    topic: "Industry use cases",
    tags: ["compliance", "grc", "gdpr", "dora", "nis2", "eu ai act", "control mapping", "gap analysis"],
    summary:
      "Paste an internal control and see which obligations it maps to across GDPR, DORA, NIS2, the EU AI Act, PCI DSS and SOC 2, with a framework filter in the same SQL query.",
    tab: "compliance",
    kicker: "Industry use cases · GRC",
    intro:
      "One internal control can touch half a dozen regulations. Mapping them by hand takes a compliance team days. Here you paste a control, and NebulaDB finds the obligations it relates to across frameworks, ranked by meaning. The obligations are plain-English paraphrases written for the demo, not legal text.",
    setup: seeded,
    segments: [
      {
        chapter: "Paste a control",
        say: "Take an incident response control. Security incidents are triaged by the on-call engineer, reported to the security chief within forty-eight hours, and customers are told when the investigation closes.",
        cap: "Internal control: incident triage → CISO within 48 hours",
        act: async (h) => {
          await h.hlText("Internal control or policy statement", "label");
          await h.sleep(1500);
        },
      },
      {
        say: "Run sends one query: semantic match on the control text, against a bucket of obligations from six frameworks. No keyword rules, and no hand-built mapping table.",
        cap: "<b>semantic_match</b> across GDPR · DORA · NIS2 · EU AI Act · PCI DSS · SOC 2",
        act: async (h) => {
          await h.hl(null);
          await h.clickBtn(/^Run$/);
          await h.waitIdle();
          await h.scrollToText("semantic_match");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        chapter: "Obligations across frameworks",
        say: "The top matches are all about incidents, from different regulations. The NIS2 early warning, SOC 2 incident evaluation, the GDPR breach notification, and DORA incident reporting. None of them use the words on-call or CISO.",
        cap: "NIS2 · SOC 2 · GDPR · DORA — <b>incident obligations</b>, ranked by meaning",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Mapped obligations", "start");
          await outline(h, "Mapped obligations");
        },
      },
      {
        say: "Now the gaps are easy to spot. NIS2 asks for an early warning within twenty-four hours, GDPR for notification within seventy-two. A forty-eight hour internal report, with customers told at the end, needs a second look.",
        cap: "NIS2: early warning within <b>24 h</b> · control: CISO within <b>48 h</b>",
        act: (h) => row(h, "Incident early warning"),
      },
      {
        chapter: "Filter by framework",
        say: "A different control: our support assistant is a language model, and its replies go out under the agent's name. Limit the search to the EU AI Act, and run it.",
        cap: "Control: LLM replies sent under the agent's name · framework = <b>EU AI Act</b>",
        act: async (h) => {
          await h.hl(null);
          await scenario(h, "Chatbot disclosure");
          await h.scrollToText("framework = 'EU AI Act'");
        },
      },
      {
        say: "The query gains one line, framework equals EU AI Act, and only AI Act obligations come back.",
        cap: "<b>AND framework = 'EU AI Act'</b>",
        act: (h) => h.hlText("semantic_match", "pre"),
      },
      {
        say: "Top of the list is the transparency obligation: people must be told when they are talking to AI. Exactly the duty this control puts at risk.",
        cap: "Top match: <b>EU AI Act Art. 50 · Transparency to users</b>",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Mapped obligations", "start");
          await row(h, "Transparency to users");
        },
      },
      {
        chapter: "Hand-off to the gap analyst",
        say: "Next to the results, the gap analyst chat reads only these obligations, so a draft gap analysis starts from the right rules. Your GRC team then confirms it against the official text.",
        cap: "Gap analyst: grounded only on the mapped obligations",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Gap analyst", "start");
          await outline(h, "Gap analyst");
        },
      },
    ],
    end: {
      say: "Controls mapped to obligations across six frameworks, by meaning, with framework filters in plain SQL. The slow part of a compliance review, done in seconds.",
      title: "Map once, comply everywhere",
      sub: "One control, matched to GDPR, DORA, NIS2, EU AI Act, PCI DSS and SOC 2 obligations in one query.",
      stats: [["6", "frameworks"], ["1", "SQL query"], ["by meaning", "not keywords"]],
    },
  },
];
