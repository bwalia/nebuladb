/** Amazon Bedrock, Converse API, with a Bedrock API key. This app's own model connection: NebulaDB's is not used. */
export interface Reply {
  text: string;
  tokensIn: number;
  tokensOut: number;
}

export class ModelError extends Error {}

export class Bedrock {
  private key: string;
  private base: string;
  constructor(key: string, region: string, base = "") {
    this.key = key;
    this.base = base || `https://bedrock-runtime.${region}.amazonaws.com`;
  }

  async ask(model: string, p: { system: string; user: string }, maxTokens: number, signal: AbortSignal): Promise<Reply> {
    const body = JSON.stringify({ system: [{ text: p.system }], messages: [{ role: "user", content: [{ text: p.user }] }], inferenceConfig: { maxTokens } });
    for (let attempt = 0; ; attempt++) {
      let status = 0;
      try {
        const r = await fetch(`${this.base}/model/${encodeURIComponent(model)}/converse`, { method: "POST", headers: { authorization: `Bearer ${this.key}`, "content-type": "application/json" }, body, signal: AbortSignal.any([signal, AbortSignal.timeout(60_000)]) });
        status = r.status;
        if (r.ok) {
          const j: any = await r.json();
          const text = (j.output?.message?.content ?? []).map((b: any) => b.text ?? "").join("").trim();
          if (j.stopReason === "end_turn" && text) return { text, tokensIn: j.usage?.inputTokens ?? 0, tokensOut: j.usage?.outputTokens ?? 0 };
          throw new ModelError(`The AI model stopped early (${j.stopReason ?? "no reason"}). Please try again.`);
        }
        console.error(`bedrock ${model}: ${status} ${(await r.text()).slice(0, 200)}`);
      } catch (e) {
        if (e instanceof ModelError || signal.aborted) throw e;
        if (!status) console.error(`bedrock ${model}: ${(e as Error).message}`);
      }
      if (attempt >= 1 || (status && status !== 429 && status < 500)) throw new ModelError(status === 429 ? "The AI model is busy. Please try again in a minute." : "The AI model could not be reached. Your case is safe. Please try again.");
      await new Promise((r) => setTimeout(r, 1200));
    }
  }
}
