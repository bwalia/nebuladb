// Business apps (part B): incident copilot, contract review, support desk,
// policy desk, RFP responder, onboarding concierge.

/* ------------------------------ helpers ------------------------------ */
const clearHl = (h) => h.page.evaluate(() => document.querySelectorAll(".tour-hl").forEach((e) => e.classList.remove("tour-hl")));

/** Scroll a locator into view and outline it. */
const hlLoc = async (h, loc, block = "center") => {
  await loc.first().evaluate((e, b) => e.scrollIntoView({ behavior: "smooth", block: b }), block);
  await h.sleep(700);
  await clearHl(h);
  await loc.first().evaluate((e) => e.classList.add("tour-hl"));
};

/** A Panel / GroundedChat card by its exact h3 title. */
const panel = (h, title) =>
  h.main.locator("section.card", { has: h.page.locator("h3", { hasText: new RegExp(`^${title}$`) }) }).first();

/** A pipeline-trace row by its label. */
const step = (h, label) => h.main.locator("ol > li", { hasText: label }).first();

/** Wait until the chat card titled `title` has `n` finished turns. */
const waitAnswer = (h, title, n = 1, timeout = 150000) =>
  h.page.waitForFunction(
    ([t, k]) => {
      const card = [...document.querySelectorAll("main section.card")].find((s) => s.querySelector("h3")?.textContent?.trim() === t);
      if (!card) return false;
      return (card.innerText.match(/total \d+ ms/g) ?? []).length >= k;
    },
    [title, n],
    { timeout }
  );

/** Show the latest answer in a chat card and open its source list. */
const showAnswer = async (h, title) => {
  const card = panel(h, title);
  await card.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
  await h.sleep(700);
  const bubble = card.locator("div.rounded-bl-sm").last();
  // Long answers: show the start of the reply, not the bottom of the scroller.
  await bubble.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "start" }));
  await h.sleep(700);
  await clearHl(h);
  await bubble.evaluate((e) => e.classList.add("tour-hl"));
};

/** Choose an option in the n-th <select> in <main>. */
const pick = async (h, sel, value) => {
  const s = h.main.locator(sel).first();
  await s.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
  await h.sleep(400);
  await s.selectOption(value);
  await h.sleep(600);
};

export default [
  /* ============================ Incident Copilot ============================ */
  {
    slug: "incident-copilot",
    title: "Incident Copilot",
    topic: "Business apps",
    tags: ["incident response", "sre", "postmortems", "runbooks", "root cause", "on-call", "alert triage", "rag"],
    summary:
      "Paste a live alert and NebulaDB finds the most similar past incidents and runbooks with semantic SQL, triages the likely root cause from that evidence, then a grounded chat helps the incident commander.",
    tab: "incidents",
    kicker: "Business apps",
    intro:
      "When production breaks, the fastest fix is usually one your team has already found. It is written down in a postmortem from last year, but nobody can find it at three in the morning. Incident Copilot finds it in seconds.",
    setup: async (h) => {
      await h.waitText("runbooks ready", 120000).catch(() => h.waitText("Seeded", 120000));
    },
    segments: [
      {
        chapter: "A live alert",
        say: "Card payments are failing. The on-call engineer pastes in the alert: a spike of server errors on card authorisations, starting six minutes after a new release went out.",
        cap: "Live alert: <b>5xx spike</b> on payments-api, just after a release",
        act: async (h) => {
          await h.clickBtn("PaymentsApi5xxRateHigh after deploy");
          await hlLoc(h, h.main.locator("textarea"));
        },
      },
      {
        chapter: "Similar incidents, in SQL",
        say: "Analyse alert runs a plain SQL query. Semantic match compares the alert with every past postmortem by meaning, not keywords. Service, severity, time and signal filters just add to the same WHERE clause.",
        cap: "<b>semantic_match</b> over every postmortem — filters join the same query",
        act: async (h) => {
          await h.clickBtn("Analyse alert");
          await h.waitText("Triage (in browser)", 60000);
          await hlLoc(h, step(h, "Similar past incidents"), "start");
        },
      },
      {
        say: "A second query finds the matching runbooks. The past incidents and runbooks come back in a fraction of a second.",
        cap: "Second query: the <b>runbooks</b> that match the alert",
        act: (h) => hlLoc(h, step(h, "Relevant runbooks"), "center"),
      },
      {
        chapter: "Triage before any AI",
        say: "Before any language model is involved, the app triages from the evidence. The closest incidents vote on the likely root cause, weighted by similarity. It estimates time to recover, and spots that the alert mentions a release.",
        cap: "Deterministic triage: <b>root-cause vote</b>, expected MTTR, release suspected",
        act: (h) => hlLoc(h, panel(h, "Triage"), "start"),
      },
      {
        say: "Below are the matching postmortems, most similar first. The top one is a card authorisation failure after an earlier payments release, fixed by rolling back.",
        cap: "Closest past incident: <b>authorisations failing after a rollout</b> → rolled back",
        act: (h) => hlLoc(h, panel(h, "Similar past incidents").locator("li").first(), "center"),
      },
      {
        chapter: "Ask the incident commander",
        say: "Now the engineer asks the chat for the most likely root cause. The model may only read the live alert, the top five incidents and the top three runbooks.",
        cap: "Grounded on the alert, <b>5 incidents</b> and <b>3 runbooks</b> — nothing else",
        act: async (h) => {
          await clearHl(h);
          await h.clickBtn("What's the most likely root cause?");
        },
      },
      {
        say: "It may only suggest commands that appear in a runbook. These are the runbooks it can draw on, each marked with its risk level.",
        cap: "Commands only from runbooks · <b>risk level</b> on each",
        act: async (h) => {
          await hlLoc(h, panel(h, "Runbooks"), "center");
          await waitAnswer(h, "Incident commander chat");
        },
      },
      {
        say: "The answer ranks the hypotheses, each tied to the past incidents behind it, and every source it read is listed underneath.",
        cap: "Ranked hypotheses, tied to <b>past incidents</b> · sources listed",
        act: async (h) => {
          await showAnswer(h, "Incident commander chat");
        },
      },
      {
        chapter: "Close the loop",
        say: "Once it's fixed, the incident is recorded back into NebulaDB, so the next alert like this one finds it as evidence.",
        cap: "Record the fix → <b>evidence</b> for the next alert",
        act: (h) => hlLoc(h, panel(h, "Record as incident"), "center"),
      },
    ],
    end: {
      say: "Similar incidents, runbooks and a grounded incident chat, from two SQL queries in NebulaDB. Your postmortems finally pay you back.",
      title: "Your postmortems, on call",
      sub: "Semantic SQL over past incidents and runbooks, deterministic triage, and a chat grounded on the evidence.",
      stats: [["2", "SQL queries"], ["0", "LLM calls to triage"], ["9", "sources per answer"]],
    },
  },

  /* ============================ Contract Review ============================ */
  {
    slug: "contract-review",
    title: "Contract Review",
    topic: "Business apps",
    tags: ["contract review", "legal", "playbook", "redline", "clauses", "liability", "procurement", "rag"],
    summary:
      "A vendor contract is split into clauses, each matched against the buyer's legal playbook with semantic SQL and checked by red-flag rules, then a chat drafts redlines from the playbook.",
    tab: "contracts",
    kicker: "Business apps",
    intro:
      "Every vendor sends their own contract, and every contract hides the same few traps. Legal teams have a playbook for them, but checking each clause by hand takes hours. Here, NebulaDB checks every clause against the playbook in seconds.",
    setup: async (h) => {
      await h.waitText("Playbook ready", 120000).catch(() => h.waitText("Playbook seeded", 120000));
    },
    segments: [
      {
        chapter: "The contract and the playbook",
        say: "This is a vendor's standard subscription agreement. The buyer's playbook holds the positions legal prefers, will fall back to, and will never accept.",
        cap: "Vendor contract in · buyer's <b>playbook</b> in NebulaDB",
        act: (h) => hlLoc(h, h.main.locator("textarea"), "center"),
      },
      {
        say: "Click review. The contract is split into numbered clauses, and each one is indexed into its own NebulaDB bucket, so the chat can search it later.",
        cap: "Split into clauses → <b>indexed</b> into a per-contract bucket",
        act: async (h) => {
          await h.clickBtn(/Review contract|Re-run review/);
          await h.waitText("Missing-clause check", 90000);
          await hlLoc(h, step(h, "Index clauses"), "center");
        },
      },
      {
        say: "Then every clause is matched against the playbook with a semantic SQL query: the nearest positions by meaning. Plain rules then check for the red flags a lawyer looks for first.",
        cap: "One <b>semantic_match</b> per clause + deterministic red-flag rules",
        act: (h) => hlLoc(h, step(h, "vs playbook"), "center"),
      },
      {
        chapter: "Risk summary",
        say: "The result is a risk summary. High and medium issues, who must sign off, legal, finance or security, and protections the contract is missing altogether.",
        cap: "Risks by level · <b>approvers</b> · missing protections",
        act: (h) => hlLoc(h, panel(h, "Risk summary"), "start"),
      },
      {
        chapter: "Clause by clause",
        say: "Each clause shows its matched playbook position and similarity score. Take limitation of liability. The customer's liability is unlimited, while the vendor's is capped.",
        cap: "Liability clause: <b>reverse asymmetry</b> flagged high",
        act: async (h) => {
          const list = panel(h, "Clauses");
          await list.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "start" }));
          await h.sleep(600);
          const btn = list.locator("button", { hasText: "Limitation of Liability" }).first();
          await btn.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await h.sleep(500);
          await btn.click();
          await h.sleep(500);
          await hlLoc(h, btn, "center");
        },
      },
      {
        say: "Next to it, the playbook position: the preferred wording, the fallback, and the red lines.",
        cap: "Playbook: <b>preferred</b> · fallback · red lines",
        act: (h) => hlLoc(h, panel(h, "Clauses").locator("div.rounded-md.border.p-3").first(), "center"),
      },
      {
        chapter: "Redline chat",
        say: "Now ask the chat to redline the liability clause to our fallback. It reads this clause, the matching playbook position, and the review findings.",
        cap: "Ask: <b>redline to our fallback</b> — grounded on clause + playbook + findings",
        act: async (h) => {
          await clearHl(h);
          await h.clickBtn("Redline the liability clause to our fallback");
          await h.sleep(800);
          await panel(h, "Ask about this contract").evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await waitAnswer(h, "Ask about this contract");
        },
      },
      {
        say: "It drafts replacement wording from the playbook, and the sources it read are listed under the answer. A lawyer still makes the call, but starts from a draft.",
        cap: "Replacement wording from the playbook · <b>sources listed</b>",
        act: async (h) => {
          await showAnswer(h, "Ask about this contract");
        },
      },
    ],
    end: {
      say: "Every clause checked against your playbook, risks routed to the right approver, and redlines drafted from your own positions. All on NebulaDB.",
      title: "Review against your playbook",
      sub: "Clauses matched by semantic SQL, red-flag rules, missing protections and a redline chat.",
      stats: [["15", "clauses reviewed"], ["1", "SQL query per clause"], ["3", "approver groups"]],
    },
  },

  /* ============================ Support Desk ============================ */
  {
    slug: "support-desk",
    title: "Support Desk",
    topic: "Business apps",
    tags: ["customer support", "ticket triage", "helpdesk", "sla", "nearest neighbours", "reply drafts", "knowledge base"],
    summary:
      "Each new ticket is triaged by its nearest resolved tickets in NebulaDB, checked against the help centre, and answered with a reply draft grounded on those articles.",
    tab: "support",
    kicker: "Business apps",
    intro:
      "Support teams spend the first minutes of every ticket working out what it is, how urgent it is, and who should take it. Your past tickets already know. Support Desk asks them.",
    setup: async (h) => {
      await h.waitText("corpus ready", 120000);
      await h.waitText("Similarity-weighted vote", 60000);
    },
    segments: [
      {
        chapter: "The inbox",
        say: "This is the inbox of an invoicing app. The first ticket is from an enterprise customer: invoices stuck at month end, and they ask if there's an outage.",
        cap: "Enterprise customer: <b>invoices stuck</b> at month end",
        act: async (h) => {
          await hlLoc(h, panel(h, "Inbox").locator("li").first(), "center");
          await h.sleep(2500);
          await hlLoc(h, panel(h, "Invoices stuck in Sending — month end today"), "start");
        },
      },
      {
        chapter: "Triage by nearest neighbours",
        say: "NebulaDB finds the twelve most similar resolved tickets with one semantic SQL query. Those neighbours vote on the category, the priority and the team, weighted by how similar they are.",
        cap: "12 nearest resolved tickets → <b>similarity-weighted vote</b>",
        act: async (h) => {
          await hlLoc(h, step(h, "Similar resolved tickets"), "start");
          await h.sleep(3000);
          await hlLoc(h, step(h, "Similarity-weighted vote"), "center");
        },
      },
      {
        say: "Simple rules add what a vote can't see: a possible outage, time pressure and a frustrated tone. So the priority is raised to P1, and the enterprise plan sets a one hour first response.",
        cap: "Rules raise it to <b>P1</b> · enterprise SLA: 1 hour",
        act: (h) => hlLoc(h, h.main.locator("div.rounded-md.border.p-3", { hasText: "first response due" }).first(), "center"),
      },
      {
        say: "Here are the neighbours that voted. The closest is an earlier ticket where no invoices were sending for anyone, handled as a P1 by engineering.",
        cap: "Closest past ticket: <b>no invoices sending</b> · P1 · engineering",
        act: (h) => hlLoc(h, panel(h, "Similar resolved tickets").locator("li").first(), "center"),
      },
      {
        chapter: "Could they self-serve?",
        say: "A second query searches the help centre, filtered to the predicted category. The top score is the deflection confidence: could the customer have solved this themselves?",
        cap: "Help-centre search, <b>filtered to the category</b> · deflection confidence",
        act: (h) => hlLoc(h, panel(h, "Help-centre articles"), "center"),
      },
      {
        chapter: "A grounded reply draft",
        say: "Now draft a reply. The model reads only the ticket, these articles and the closest past resolutions, and may only give fix steps that are in the help centre.",
        cap: "Draft grounded on the <b>ticket</b>, <b>articles</b> and past resolutions",
        act: async (h) => {
          await clearHl(h);
          await h.clickBtn("Draft a reply to the customer");
          await h.sleep(800);
          await panel(h, "Draft reply").evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await waitAnswer(h, "Draft reply");
        },
      },
      {
        say: "The draft comes back in plain UK English, with the sources it read listed underneath. An agent still checks every line before it goes out.",
        cap: "A first draft · <b>sources listed</b> · an agent checks it before sending",
        act: async (h) => {
          await showAnswer(h, "Draft reply");
        },
      },
      {
        chapter: "Resolve and learn",
        say: "When the ticket is solved, resolve and learn writes the outcome back to the tickets bucket. The next similar ticket votes with it.",
        cap: "Resolve &amp; learn → the next ticket <b>votes with it</b>",
        act: (h) => hlLoc(h, panel(h, "Resolve & learn"), "center"),
      },
    ],
    end: {
      say: "Triage from your own ticket history, an SLA set by rules, and reply drafts grounded on your help centre. All from NebulaDB.",
      title: "Triage with your own history",
      sub: "Nearest resolved tickets vote, rules set the SLA, and replies are grounded on the help centre.",
      stats: [["12", "neighbours vote"], ["2", "SQL queries"], ["P1", "raised by rules"]],
    },
  },

  /* ============================ Policy Desk ============================ */
  {
    slug: "policy-desk",
    title: "Policy Desk",
    topic: "Business apps",
    tags: ["policy", "hr", "employee handbook", "security policy", "expenses", "internal q&a", "citations"],
    summary:
      "Employees ask HR, security or finance policy questions; NebulaDB retrieves the matching clauses with a department filter in one SQL query, and the answer is grounded on them.",
    tab: "policy",
    kicker: "Business apps",
    intro:
      "Can I work abroad? Who approves this expense? People ask the same policy questions every week, and the answers are spread across handbooks owned by different teams. Policy Desk answers from the policies themselves.",
    setup: async (h) => {
      await h.waitText("policies ready", 120000).catch(() => h.waitText("Seeded", 120000));
    },
    segments: [
      {
        chapter: "Ask a policy question",
        say: "An employee asks: can I work from Spain for three weeks next quarter, and do I need approval? The scenario also sets the department filter to HR.",
        cap: "“Can I work from Spain for three weeks?” · department: <b>hr</b>",
        act: async (h) => {
          await h.clickBtn("Remote work abroad");
          await hlLoc(h, h.main.locator("textarea"), "center");
          await h.sleep(2500);
          await hlLoc(h, h.main.locator("select").first(), "center");
        },
      },
      {
        chapter: "One SQL query",
        say: "Find policies runs one SQL query. Semantic match on the policy text, and department equals HR. The filter is part of the same query, not a separate step.",
        cap: "<b>semantic_match</b> AND department = 'hr' — one query",
        act: async (h) => {
          await h.clickBtn("Find policies");
          await h.waitText("Matched policies", 60000);
          await hlLoc(h, step(h, "Policy retrieval"), "center");
        },
      },
      {
        say: "The matching clauses come back ranked by similarity. The top one is the flexible and remote working policy, owned by People Ops.",
        cap: "Top match: <b>POL-HR-12</b> · Flexible and remote working",
        act: (h) => hlLoc(h, panel(h, "Matched policies").locator("li").first(), "center"),
      },
      {
        chapter: "A grounded answer",
        say: "Now ask the policy advisor to summarise the approval steps. It answers only from these clauses. If they don't cover the question, it says who to ask instead.",
        cap: "Answers <b>only</b> from the matched clauses",
        act: async (h) => {
          await clearHl(h);
          await h.clickBtn("Summarise the approval steps I need.");
          await h.sleep(800);
          await panel(h, "Policy advisor").evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await waitAnswer(h, "Policy advisor");
        },
      },
      {
        say: "The answer comes back with the policy clauses it read listed underneath, so anyone can check the exact wording.",
        cap: "Answer + the <b>policy clauses</b> it read",
        act: async (h) => {
          await showAnswer(h, "Policy advisor");
        },
      },
      {
        chapter: "Another department",
        say: "A different question: my laptop was stolen on a train, what do I do in the first hour? The filter moves to security, and the security policies come back instead.",
        cap: "Stolen laptop → filter: <b>security</b>",
        act: async (h) => {
          await clearHl(h);
          await h.top();
          await h.clickBtn("Laptop lost");
          await h.clickBtn("Find policies");
          await h.waitIdle();
          await h.sleep(800);
          await hlLoc(h, panel(h, "Matched policies"), "start");
        },
      },
    ],
    end: {
      say: "Policy answers grounded on your own handbooks, filtered by department in one SQL query. Fewer tickets for People Ops, and answers people can check.",
      title: "Answers from your own policies",
      sub: "Semantic match plus a department filter in one SQL query, and answers grounded on the clauses.",
      stats: [["1", "SQL query"], ["6", "department filters"], ["≤ 6", "clauses per answer"]],
    },
  },

  /* ============================ RFP Responder ============================ */
  {
    slug: "rfp-responder",
    title: "RFP Responder",
    topic: "Business apps",
    tags: ["rfp", "proposals", "bid writing", "sales", "security questionnaire", "capabilities", "past proposals"],
    summary:
      "A buyer's RFP question is matched against capability sheets and past won and lost proposals with semantic SQL, and a draft answer is written from that evidence only.",
    tab: "rfp",
    kicker: "Business apps",
    intro:
      "Answering a big RFP means hundreds of questions, and most have been answered before, in a capability sheet or a past proposal. The hard part is finding the right words, and being honest about the gaps. RFP Responder does both.",
    setup: async (h) => {
      await h.waitText("past proposals ready", 120000).catch(() => h.waitText("Seeded", 120000));
    },
    segments: [
      {
        chapter: "The buyer's question",
        say: "A bank asks about encryption. Encryption at rest and in transit, whether they can use their own keys in their AWS account, and how keys are rotated.",
        cap: "Q1 · <b>Encryption &amp; keys</b> · segment: security",
        act: async (h) => {
          await h.clickBtn("Q1 · Encryption");
          await hlLoc(h, h.main.locator("div.rounded-md", { hasText: "Describe encryption at rest" }).first(), "center");
        },
      },
      {
        chapter: "Two queries, two sources",
        say: "Retrieve evidence runs two SQL queries. One searches the capability sheets, the other searches past proposals, both with semantic match, and both filtered to the security segment.",
        cap: "Capability sheets + past proposals · <b>semantic_match</b> AND segment = 'security'",
        act: async (h) => {
          await h.clickBtn("Retrieve evidence");
          await h.waitText("Past proposal excerpts", 60000);
          await h.sleep(500);
          await hlLoc(h, step(h, "Capability sheets"), "center");
          await h.sleep(3500);
          await hlLoc(h, step(h, "Past proposal excerpts"), "center");
        },
      },
      {
        say: "The evidence is the encryption capability sheet, and a past proposal we lost, on the timeline for customer managed keys. That loss matters. It tells the writer where we are weak.",
        cap: "Capability sheet + a <b>lost</b> proposal on CMK",
        act: (h) => hlLoc(h, panel(h, "Evidence"), "center"),
      },
      {
        chapter: "A grounded draft",
        say: "Now ask for the matrix answer. The writer is told to use only this evidence, never to invent certifications or customers, and to call out gaps honestly.",
        cap: "Draft from the evidence only · <b>gaps called out</b>",
        act: async (h) => {
          await clearHl(h);
          await h.clickBtn("Draft the matrix answer.");
          await h.sleep(800);
          await panel(h, "Draft response").evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await waitAnswer(h, "Draft response");
        },
      },
      {
        say: "The draft comes back ready for the response matrix, with the documents it read listed underneath. A bid manager checks it, instead of writing it from scratch.",
        cap: "A matrix draft · <b>evidence listed</b> · reviewed, not rewritten",
        act: async (h) => {
          await showAnswer(h, "Draft response");
        },
      },
    ],
    end: {
      say: "RFP answers drafted from your own capability sheets and past proposals, wins and losses, with the evidence attached. All in NebulaDB.",
      title: "Answer RFPs from evidence",
      sub: "Capability sheets and past proposals retrieved with semantic SQL, then a draft written from that evidence only.",
      stats: [["2", "SQL queries"], ["won + lost", "proposals as evidence"], ["1", "segment filter on both"]],
    },
  },

  /* ============================ Onboarding Concierge ============================ */
  {
    slug: "onboarding-concierge",
    title: "Onboarding Concierge",
    topic: "Business apps",
    tags: ["onboarding", "new hire", "employee handbook", "day one checklist", "hr", "role based", "concierge"],
    summary:
      "A new hire gets a day-one checklist for their role and a concierge that answers from the handbook, filtered to their role and company-wide docs in one SQL query.",
    tab: "onboarding",
    kicker: "Business apps",
    intro:
      "A new starter's first week is full of small questions. How do I get on the VPN? Where is the code? Who do I ask? Onboarding Concierge answers them from the handbook, for their role.",
    setup: async (h) => {
      await h.waitText("onboarding docs ready", 120000).catch(() => h.waitText("Seeded", 120000));
    },
    segments: [
      {
        chapter: "A checklist for the role",
        say: "A new engineer starts today. They get a day-one checklist: laptop, sign-in and security, payroll, benefits, and their development environment.",
        cap: "Day-one checklist for an <b>engineer</b>",
        act: (h) => hlLoc(h, h.main.locator("ul.grid").first(), "center"),
      },
      {
        say: "The checklist follows the role. Switch to sales, and the developer setup is replaced by a CRM and territory briefing.",
        cap: "Role: <b>sales</b> → CRM &amp; territory briefing",
        act: async (h) => {
          await pick(h, "select", "sales");
          await hlLoc(h, h.main.locator("label", { hasText: "OB-SAL-01" }).first(), "center");
          await h.sleep(2500);
          await pick(h, "select", "engineering");
        },
      },
      {
        say: "Back to engineering. Tick items off as you go.",
        cap: "Tick items off as you go",
        act: async (h) => {
          await clearHl(h);
          for (const id of ["OB-IT-01", "OB-IT-02"]) {
            await h.main.locator("label", { hasText: id }).locator("input").check();
            await h.sleep(700);
          }
        },
      },
      {
        chapter: "Search, filtered by role",
        say: "Now a question: how do I get GitHub access and clone the platform monorepo? Search handbook runs one SQL query. Semantic match on the text, and the audience must be engineering, or company-wide.",
        cap: "<b>semantic_match</b> AND role IN ('engineering', 'all')",
        act: async (h) => {
          await h.clickBtn("Repo access");
          await h.clickBtn("Search handbook");
          await h.waitText("Handbook hits", 60000);
          await hlLoc(h, step(h, "Handbook retrieval"), "center");
        },
      },
      {
        say: "So a new engineer never gets the sales playbook. The top hit is the engineering day-one setup guide, followed by company-wide docs.",
        cap: "Top hit: <b>engineering day-one setup</b>, then company-wide docs",
        act: (h) => hlLoc(h, panel(h, "Handbook hits"), "center"),
      },
      {
        chapter: "Ask the concierge",
        say: "Then ask the concierge: what should I do before lunch on day one? It answers from those handbook hits only.",
        cap: "Answers from the <b>role-filtered</b> handbook hits only",
        act: async (h) => {
          await clearHl(h);
          await h.clickBtn("What should I do before lunch on day one?");
          await waitAnswer(h, "Ask the concierge");
          await showAnswer(h, "Ask the concierge");
        },
      },
      {
        say: "The answer is concrete about tools and who to ask, with the handbook pages it read listed underneath. Fewer interruptions for the team, and a faster first week.",
        cap: "Concrete steps · <b>handbook sources</b> listed",
      },
    ],
    end: {
      say: "A checklist for each role, and a concierge that answers from the right part of the handbook, with one SQL query in NebulaDB.",
      title: "A better first week",
      sub: "Role-filtered handbook search in one SQL query, and answers grounded on what it finds.",
      stats: [["1", "SQL query"], ["3", "roles"], ["role + all", "audiences searched"]],
    },
  },
];
