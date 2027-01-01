import path from "node:path";
import { createApp } from "./app.ts";
import { Bedrock } from "./bedrock.ts";
import { Nebula } from "./nebula.ts";
import { Store } from "./store.ts";

const need = (name: string): string => {
  const v = process.env[name]?.trim();
  if (!v) {
    console.error(`${name} is not set`);
    process.exit(1);
  }
  return v;
};
const env = process.env;
const db = new Nebula(need("NEBULA_URL"), env.NEBULA_API_KEY);
const store = new Store(db, env.BUCKET_PREFIX || "familylaw_app", Number(env.KEEP_DAYS || 3) * 86_400_000);
const llm = new Bedrock(need("BEDROCK_API_KEY"), env.BEDROCK_REGION || "eu-west-2", env.BEDROCK_BASE);
const app = createApp(
  {
    password: need("DEMO_PASSWORD"), secret: need("SESSION_SECRET"), web: path.resolve(import.meta.dirname, "../web/dist"),
    planModel: env.PLAN_MODEL || "anthropic.claude-haiku-5-5", answerModel: env.ANSWER_MODEL || "anthropic.claude-opus-5-5",
    perDay: Number(env.QUESTIONS_PER_DAY || 200), perHour: Number(env.QUESTIONS_PER_HOUR || 30), secureCookie: env.INSECURE_COOKIE !== "1",
  },
  db, store, llm,
);

for (let wait = 1; ; wait = Math.min(wait * 2, 30)) {
  try {
    await store.init();
    break;
  } catch (e) {
    console.error(`NebulaDB is not ready (${(e as Error).message}). Trying again in ${wait}s.`);
    await new Promise((r) => setTimeout(r, wait * 1000));
  }
}
setInterval(() => void store.tidy().catch((e) => console.error("tidy:", e.message)), 1_800_000).unref();
const port = Number(env.PORT || 8080);
app.listen(port, () => console.log(`family-law-ai on :${port}, NebulaDB at ${env.NEBULA_URL}`));
process.on("SIGTERM", () => {
  app.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 20_000).unref();
});
