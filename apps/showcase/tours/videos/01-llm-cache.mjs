// Semantic cache for LLM queries.
const run = async (h, scenario) => {
  await h.clickBtn(scenario);
  await h.sleep(500);
  await h.clickBtn(/^Run$/);
  await h.waitIdle();
};

const setThreshold = async (h, ...values) => {
  const slider = h.main.locator('input[type="range"]').first();
  await slider.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
  await h.sleep(500);
  for (const v of values) {
    await slider.fill(String(v));
    await h.sleep(900);
  }
};

export default [
  {
    slug: "semantic-llm-cache",
    title: "Semantic LLM Cache",
    topic: "LLM cache",
    tags: ["semantic cache", "llm", "tokens", "cost", "latency", "similarity threshold", "multi-tenant"],
    summary:
      "Serve answers to paraphrased prompts from NebulaDB instead of calling the model again: nearest cached prompt, a similarity threshold, and per-tenant isolation in one SQL query.",
    tab: "semcache",
    kicker: "LLM cache",
    intro:
      "Most questions people ask a chatbot have been asked before, just in different words. A semantic cache stores every answered prompt as a vector in NebulaDB. When a new prompt is close enough in meaning, the cached answer is served, and the model is never called.",
    setup: async (h) => {
      await h.waitText("cached answers ready", 120000).catch(() => h.waitText("Seeded", 120000));
    },
    segments: [
      {
        chapter: "A paraphrase hits the cache",
        say: "A support bot already answered: how do I reset my password? Now a user types: I forgot my password, how can I set a new one. Not a single phrase matches, but the meaning does.",
        cap: "New prompt, different words → <b>same meaning</b>",
        act: (h) => run(h, "Paraphrase → hit"),
      },
      {
        say: "It's one SQL query. Semantic match on the prompt, filtered to this tenant, so one bot can never be served another bot's answers.",
        cap: "<b>semantic_match</b> + tenant filter — one SQL query",
        act: async (h) => {
          await h.scrollToText("semantic_match");
          await h.hlText("semantic_match", "pre");
        },
      },
      {
        say: "The nearest cached prompt scores above the threshold, so the answer is served straight from NebulaDB. No tokens spent, and the user waits milliseconds instead of seconds.",
        cap: "Above threshold → <b>cache hit</b> · tokens and latency saved",
        act: async (h) => {
          await h.hl(null);
          await h.scrollToText("Cache decision", "start");
          await h.hlText("Cache hit");
        },
      },
      {
        chapter: "The threshold is the policy",
        say: "The threshold is the whole policy. Drag it up and the same prompt becomes a miss. Lower means more hits, but more risk of serving the wrong answer. Higher is safer, with more model calls.",
        cap: "Raise the threshold → <b>safer</b>, more LLM calls",
        act: async (h) => {
          await h.hl(null);
          const slider = h.main.locator('input[type="range"]').first();
          await slider.evaluate((e) => e.scrollIntoView({ behavior: "smooth", block: "center" }));
          await h.sleep(600);
          await h.sleep(2500);
          for (const v of [0.87, 0.9, 0.95]) {
            await slider.fill(String(v));
            await h.sleep(1100);
          }
          await h.hlText("Cache miss");
        },
      },
      {
        chapter: "Close but different",
        say: "Now a harder one. Can I get a refund on my monthly plan? The nearest cached answer is about annual plans. Close in meaning, but a different question, and serving it would be wrong.",
        cap: "Monthly vs annual refund — <b>close, but not the same question</b>",
        act: async (h) => {
          await h.hl(null);
          await setThreshold(h, 0.85);
          await h.top();
          await run(h, "Close but different");
          await h.scrollToText("Cache decision", "start");
        },
      },
      {
        say: "This is why you look at the score and the margin, not just the top hit. A careful threshold sends this one to the model.",
        cap: "Check the score <b>and</b> the margin to the runner-up",
        act: (h) => h.hlText("top sim"),
      },
      {
        chapter: "A miss falls through to the model",
        say: "And a question nobody has asked before, about webhooks for invoice events, is a clear miss. The request goes to the model, and the new prompt and answer are written back, so the next paraphrase hits.",
        cap: "Unseen → <b>miss</b> → call the LLM, then write the answer back",
        act: async (h) => {
          await h.hl(null);
          await h.top();
          await run(h, "Unseen → miss");
          await h.scrollToText("Cache decision", "start");
          await h.hlText("Cache miss");
        },
      },
      {
        chapter: "One store, many apps",
        say: "The same bucket serves every app. Switch to the HR bot and ask how much holiday allowance employees get. The nearest cached prompt is the right one, about annual leave, but HR questions are worded more loosely, and it scores just under the threshold.",
        cap: "Per-tenant cache in one bucket · <b>HR bot</b>: right answer, just under 0.85",
        act: async (h) => {
          await h.hl(null);
          await h.top();
          await run(h, "HR tenant");
          await h.scrollToText("Cache decision", "start");
          await h.hlText("Cache miss");
        },
      },
      {
        say: "So each app tunes its own threshold. Lower it for the HR bot, and the paraphrase is served from the cache.",
        cap: "Tune the threshold <b>per app</b> → HR paraphrase served from cache",
        act: async (h) => {
          await h.hl(null);
          await h.sleep(1200);
          await setThreshold(h, 0.75, 0.65);
          await h.hlText("Cache hit");
        },
      },
    ],
    end: {
      say: "A semantic cache in front of your model: fewer tokens, faster answers, and a threshold you control. All in NebulaDB, with one SQL query.",
      title: "Pay for each answer once",
      sub: "Nearest cached prompt, a threshold you control, and per-tenant isolation in one SQL query.",
      stats: [["0", "tokens on a hit"], ["ms", "not seconds"], ["1", "SQL query"]],
    },
  },
];
