// Family Law Case Manager: every section of the page, on the invented Morgan case.
// The assistant segments use Amazon Bedrock, so record against a server that has a key.

const nav = (h, name) => h.click(`nav[aria-label="Case sections"] button:text-is("${name}")`);

/** Outline a locator and bring it into view (null clears). */
const hlLoc = async (h, loc, block = "center") => {
  await h.hl(null);
  if (!loc) return;
  await loc.evaluate((e, b) => {
    e.scrollIntoView({ behavior: "smooth", block: b });
    e.classList.add("tour-hl");
  }, block);
  await h.sleep(500);
};
const card = (h, title) => h.main.locator("section.card", { has: h.page.getByRole("heading", { name: title, exact: true }) }).first();
const open = async (h, name, title) => {
  await h.hl(null);
  await h.top();
  await nav(h, name);
  if (title) await card(h, title).waitFor();
  await h.sleep(300);
};
const answered = (h, question) => h.main.locator('section[aria-live="polite"]', { has: h.page.getByRole("heading", { name: question, exact: true }) }).first();
const ask = async (h, question, { typed = false } = {}) => {
  await h.hl(null);
  await h.scrollTo('input[aria-label="Your question"]');
  if (typed) {
    await h.type('input[aria-label="Your question"]', question, 35);
    await h.clickBtn(/^Ask$/);
  } else await h.clickBtn(question);
  await hlLoc(h, answered(h, question), "start");
};
const written = (h, question) => answered(h, question).getByText("Written by bedrock").waitFor({ timeout: 90000 });

const NEXT = "What do I need to do next, and by when?";
const BANK = "What do the bank statements show, and what should I ask?";
const LIKELY = "How much will I get?";

export default [
  {
    slug: "family-law-case-manager",
    title: "Family Law Case Manager",
    topic: "Industry use cases",
    tags: ["family law", "divorce", "legal", "form e", "court bundle", "deadlines", "financial remedy", "bedrock", "rag", "citations"],
    summary:
      "Prepare a money case on divorce in England and Wales: filing dates, an evidence-graded asset schedule, bank statement checks, a court bundle, a law library, and an assistant on Amazon Bedrock that cites its sources.",
    tab: "familylaw",
    kicker: "Industry use cases · Family law",
    intro:
      "Divorce means paperwork. Forms, deadlines, bank statements, and a court bundle with strict rules. Much of it is routine work that people pay a lawyer for by the hour. This prototype, built on NebulaDB, helps someone prepare it themselves. It covers money cases in England and Wales. The family is invented, and it is not legal advice.",
    setup: async (h) => {
      await h.waitText("Morgan and Morgan");
      // The buttons unlock once the case file and law library are in NebulaDB.
      await nav(h, "Law library");
      await h.page.waitForFunction(() => [...document.querySelectorAll("main button")].some((b) => b.textContent === "Search" && !b.disabled), null, { timeout: 60000 });
      await nav(h, "Overview");
    },
    segments: [
      {
        chapter: "The case at a glance",
        say: "Meet Alex and Sam Morgan. Neither has a lawyer, and we are helping Alex. The overview shows the hearing date, and what needs attention: tasks, assets, questions about the statements, and problems with the bundle.",
        cap: "Hearing date · tasks · assets · <b>what needs attention</b>",
        act: async (h) => {
          await h.sleep(3000);
          await hlLoc(h, h.main.locator("div.grid", { hasText: "Tasks done" }).first());
        },
      },
      {
        say: "Below that, the next five jobs, in date order. And the offer at the top never goes away: a solicitor or barrister can check the work, at any stage. It is optional.",
        cap: "Next jobs in date order · <b>lawyer review is always offered</b>",
        act: async (h) => {
          await hlLoc(h, card(h, "Do these next"));
          await h.sleep(4200);
          await hlLoc(h, h.main.locator('section[aria-label="Lawyer review offer"]'));
        },
      },
      {
        chapter: "Filing dates",
        say: "Filing dates are worked out from the hearing date, using the court rules for counting days, weekends and bank holidays. Each one links to its rule.",
        cap: "Dates come from the <b>court rules</b>, each with its source",
        act: async (h) => {
          await open(h, "Deadlines", "Filing dates");
          await h.sleep(1200);
          await hlLoc(h, h.main.locator("tbody tr").nth(1));
        },
      },
      {
        say: "If the court moves the hearing three weeks, to the twenty second of April, every date moves with it. It also handles the settlement hearing, and the final hearing.",
        cap: "Move the hearing and <b>every date moves</b>",
        act: async (h) => {
          const date = h.main.locator('input[type="date"]').first();
          await hlLoc(h, date);
          await h.sleep(800);
          await date.fill("2027-04-22");
          await h.sleep(800);
          await hlLoc(h, h.main.locator("tbody"));
          await h.sleep(4200);
          await date.fill("2027-04-01");
        },
      },
      {
        chapter: "Assets and evidence",
        say: "The money page lists every asset, debt and pension, with a grade for the evidence behind it. A statement from the bank is a B. A photo on its own is an E.",
        cap: "Every figure has an <b>evidence grade</b>, A to E",
        act: async (h) => {
          await open(h, "Money", "Assets, debts and pensions");
          await h.sleep(2500);
          await hlLoc(h, h.main.locator("tbody tr", { hasText: "Fixed savings" }));
          await h.sleep(2200);
          await hlLoc(h, h.main.locator("tbody tr", { hasText: "Wristwatch" }));
        },
      },
      {
        say: "The engagement ring is insured for six thousand eight hundred pounds, but that is the cost of replacing it, not what it would sell for. So it is listed, but not counted, until there is better evidence.",
        cap: "Weak evidence is <b>listed, not counted</b>",
        act: (h) => hlLoc(h, h.main.locator("tbody tr", { hasText: "Engagement ring" })),
      },
      {
        say: "Then try a split. Move the slider to sixty percent, and the page works out what each person would have if the home is sold. This is arithmetic, not a prediction. A court has no formula.",
        cap: "Try a split: <b>arithmetic, not a prediction</b>",
        act: async (h) => {
          await hlLoc(h, card(h, "Try a split"));
          const slider = h.main.locator('input[type="range"]');
          await slider.focus();
          for (let i = 0; i < 2; i++) {
            await h.sleep(900);
            await slider.press("ArrowRight");
          }
        },
      },
      {
        chapter: "Bank statement checks",
        say: "Next, Sam's bank statements. Plain code checks every line, with no AI involved. It found six transfers, thirteen thousand five hundred pounds in total, to an account that is not on Sam's financial form.",
        cap: "£13,500 went to an account <b>missing from Form E</b>",
        act: async (h) => {
          await open(h, "Bank statements", "Points to ask about");
          await h.sleep(3500);
          await hlLoc(h, h.main.locator("li", { hasText: "8841" }).first());
        },
      },
      {
        say: "It also found a missing month, and a page that does not add up. These are reasons to ask, not proof of anything wrong. The questions go into a draft questionnaire you can download and edit.",
        cap: "Missing month · sums that don't add up · <b>draft questionnaire</b>",
        act: async (h) => {
          await hlLoc(h, h.main.locator("li", { hasText: "No statement for September" }).first());
          await h.sleep(2600);
          await hlLoc(h, h.main.locator("tbody tr", { hasText: "November 2026" }));
          await h.sleep(3400);
          await hlLoc(h, h.main.getByRole("button", { name: "Download draft questionnaire" }));
        },
      },
      {
        chapter: "The court bundle",
        say: "The court bundle has its own rules. The checks spot a settlement letter that the judge deciding the case must not see, and messages and bank statements that normally stay out.",
        cap: "Checked against the court's <b>bundle rules</b>",
        act: async (h) => {
          await open(h, "Court bundle", "Checks against the court's bundle rules");
          await h.sleep(2200);
          await hlLoc(h, h.main.locator("li", { hasText: "settlement offer" }).first());
          await h.sleep(3800);
          await hlLoc(h, h.main.locator("li", { hasText: "WhatsApp messages with Sam" }).first());
        },
      },
      {
        say: "Take them out, and the pages renumber themselves, from one hundred and seventy pages to eighty eight. It still shows what is left to fix: a chronology that is too long, and a position statement to write.",
        cap: "Two clicks: <b>170 pages → 88</b>, renumbered",
        act: async (h) => {
          await h.hl(null);
          for (let i = 0; i < 2; i++) {
            await h.clickBtn(/^Take out$/);
            await h.sleep(900);
          }
          await hlLoc(h, h.main.locator("li", { hasText: "within the 350 limit" }).first());
          await h.sleep(3000);
          await hlLoc(h, h.main.locator("li", { hasText: "Chronology is 12 pages" }).first());
        },
      },
      {
        chapter: "The law library",
        say: "The law library holds short summaries of the rules, each linked to the official page. Search by meaning, in everyday words. Ask who pays the lawyers, and NebulaDB finds the rule on costs.",
        cap: "Search by <b>meaning</b>, then read the official page",
        act: async (h) => {
          await open(h, "Law library", "Law library");
          await h.type('input[aria-label="Search the law library"]', "who pays the lawyers?", 45);
          await h.clickBtn(/^Search$/);
          await h.main.getByRole("button", { name: "Show all" }).waitFor({ timeout: 20000 });
          await hlLoc(h, h.main.locator("li", { hasText: "Who pays the costs" }).first());
        },
      },
      {
        chapter: "The AI assistant",
        say: "Now the assistant, running on Claude in Amazon Bedrock, in the London region. Ask what to do next, and by when. It picks its tools, runs the page's own checks, and searches the case file and the law library in NebulaDB.",
        cap: "Claude on <b>Amazon Bedrock</b>, London · case file + law from NebulaDB",
        act: async (h) => {
          await open(h, "AI assistant", "AI assistant");
          await hlLoc(h, h.main.locator("select").first());
          await h.main.locator("select").first().selectOption("bedrock");
          await h.sleep(1800);
          await ask(h, NEXT);
          await written(h, NEXT);
        },
      },
      {
        say: "The answer gives the next deadline, the seventeenth of March, and every sentence points to a numbered source. Any sentence that doesn't match a source is removed before you see it.",
        cap: "Every sentence <b>cites a source</b>, or it is removed",
        act: (h) => hlLoc(h, answered(h, NEXT), "start"),
      },
      {
        say: "Try a harder one. What do the bank statements show, and what should I ask? The dates and amounts come from code. The model only puts them into words, so it isn't left to do the sums.",
        cap: "<b>Code</b> does the sums · the <b>model</b> does the wording",
        act: async (h) => {
          await ask(h, BANK);
          await written(h, BANK);
        },
      },
      {
        say: "It explains the unlisted account and the missing month, and suggests fair questions. Open how it worked this out to see each tool, each search, and how long it took.",
        cap: "Open the steps: tools, <b>SQL searches</b>, timings",
        act: async (h) => {
          const a = answered(h, BANK);
          await hlLoc(h, a, "start");
          await h.sleep(4200);
          await a.locator("summary", { hasText: "How it worked this out" }).click();
          await hlLoc(h, a.locator("details", { hasText: "How it worked this out" }));
        },
      },
      {
        chapter: "What it won't do",
        say: "It also knows when to stop. Ask how much will I get, and it declines, before any AI is asked. Nobody can promise what a judge will decide, so it points you to a lawyer instead.",
        cap: "No predictions: it <b>declines</b> and suggests a lawyer",
        act: (h) => ask(h, LIKELY, { typed: true }),
      },
      {
        say: "And safety comes before paperwork. If someone says they have been threatened, the case work stops, and the page shows who to call. That message is never written to the log.",
        cap: "Threats or harm: <b>help first</b>, and nothing is logged",
        act: (h) => ask(h, "Sam has threatened me", { typed: true }),
      },
      {
        chapter: "A lawyer's check",
        say: "When you want a second opinion, lawyer review lists ways to find a solicitor or barrister, including free help, and the questions worth asking them.",
        cap: "Solicitors · direct access barristers · <b>free help</b>",
        act: async (h) => {
          await open(h, "Lawyer review", "Get your case checked");
          await h.sleep(1500);
          await hlLoc(h, card(h, "Where to find someone"));
          await h.sleep(3200);
          await hlLoc(h, card(h, "Get your case checked"));
        },
      },
      {
        say: "One click downloads a review pack: the assets, the evidence, the deadlines, the open points, and a record of how AI was used. A lawyer can start from a tidy file, instead of a box of papers.",
        cap: "One <b>review pack</b>, ready for a lawyer to read",
        act: async (h) => {
          await h.hl(null);
          const [file] = await Promise.all([h.page.waitForEvent("download"), h.clickBtn("Download review pack")]);
          const chunks = [];
          for await (const c of await file.createReadStream()) chunks.push(c);
          // Show the real downloaded file over the page.
          await h.page.evaluate((html) => {
            const f = document.createElement("iframe");
            f.id = "tour-pack";
            f.srcdoc = html;
            f.style.cssText = "position:fixed;left:16%;top:5%;width:68%;height:82%;z-index:99990;background:#fff;border:0;border-radius:12px;box-shadow:0 20px 80px #000";
            document.body.appendChild(f);
          }, Buffer.concat(chunks).toString("utf8"));
          await h.sleep(3500);
          for (let i = 0; i < 3; i++) {
            await h.page.evaluate(() => document.getElementById("tour-pack").contentWindow.scrollBy({ top: 420, behavior: "smooth" }));
            await h.sleep(1900);
          }
        },
      },
    ],
    end: {
      say: "The case file, the law and the searches, all in NebulaDB. Checks done by code, and answers from Bedrock that show their sources. It's a prototype, and a family lawyer should check the rules before anyone relies on it. Try it yourself in the showcase.",
      title: "Prepared by you, checkable by a lawyer",
      sub: "A prototype for England and Wales, with an invented family. Not legal advice.",
      stats: [
        ["8", "sections, one case file"],
        ["4", "statement points found"],
        ["170 → 88", "bundle pages after checks"],
      ],
    },
  },
];
