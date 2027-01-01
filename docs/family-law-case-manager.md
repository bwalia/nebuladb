# Family Law Case Manager (showcase)

Showcase tab **Family Law Case Manager** (`#/tab/familylaw`), code in `apps/showcase/src/labs/familylaw/`.

A prototype for someone in **England and Wales** who is preparing their own money case on divorce. The family is invented. Nothing on the page is legal advice, and nothing is filed with a court.

| Section | What it does |
|---|---|
| Overview | Tasks done, total assets, points to ask about, bundle problems, next five tasks |
| Deadlines | Filing dates from the hearing date: clear days, weekends, bank holidays, with the rule behind each date |
| Money | Assets, debts and pensions with an evidence grade from A to E. D and E are listed but not counted. A split calculator does arithmetic only |
| Bank statements | Missing months, pages that don't add up, accounts not listed in Form E, large cash withdrawals. Drafts neutral questions |
| Court bundle | Order, page numbers and limits from PD27A. Flags settlement letters, messages and bank statements |
| Law library | 21 short summaries written for the demo, each linked to its official page, searched by meaning |
| AI assistant | Answers with sources from the case file, the law library and the page's own checks |
| Lawyer review | Optional, and offered on every screen: a pack to download, questions to ask, paid and free places to find help |

## Who does what

- **NebulaDB** holds the case file and the law library in bucket `family_law_demo`, and finds passages with `semantic_match` in SQL.
- **Code** (`agent.ts`) works out every date, total and check.
- **The AI model** picks which tools to use and words the answer. It never calculates.

For each question:

1. Code looks for danger, an emergency, a request to predict the result or decide on an offer, a request to write a witness statement, or a request to hide something. Those get a fixed reply and the model is not asked. The patterns can miss unusual wording.
2. The model picks tools. If its reply can't be read, code picks from the wording of the question.
3. The tools run, and their results become numbered sources.
4. The model answers from those sources.
5. Code removes any sentence that has no source, has a number its source doesn't contain, predicts a result, or accuses someone. If anything was removed, the model gets one chance to rewrite.

These checks catch wrong numbers and missing sources. They don't prove that a sentence reads its source correctly, so the page tells people to check.

## Use Amazon Bedrock

Any provider set up on the server appears in the page's model list. To add Bedrock:

```bash
NEBULA_AI_BEDROCK_KEY=...                            # a Bedrock API key
NEBULA_AI_BEDROCK_REGION=eu-west-2                   # the default: London
NEBULA_AI_BEDROCK_MODEL=anthropic.claude-opus-5-5    # the default
```

A plain model id is answered in the region you set. An id that starts with `eu.`, `us.` or `global.` can be answered in another region, and the model list says so. The client (`crates/nebula-llm/src/bedrock.rs`) uses the Converse API, so other Bedrock chat models such as Amazon Nova work too. IAM role sign-in is not supported.

If Bedrock fails, the server's default model answers, and the page says so. `/api/v1/ai/chat` reports this in `fallback_used`.

## Before any real case

- A family lawyer needs to check every rule. The summary of section 25 is marked as unchecked, because legislation.gov.uk was unavailable.
- Judges' guidance warns people not to put private information into AI tools. Get counsel's advice first, whichever model is used.
- The demo has no accounts, uploads or separation between users. Anyone with access to the server can read the bucket.
- No court judgments are stored. The National Archives requires a licence for AI services built on them.

## Test

```bash
cd apps/showcase && npm test
cargo test -p nebula-llm bedrock
```
