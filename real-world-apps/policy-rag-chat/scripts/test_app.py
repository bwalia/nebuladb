"""Ask the running app real questions and check what comes back."""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

APP = os.environ["APP_URL"]
failed = 0


def check(ok, what):
    global failed
    failed += not ok
    print(("PASS  " if ok else "FAIL  ") + what)


def ask(question):
    """Return the stream as [(event, data, seconds since asking)]."""
    req = urllib.request.Request(
        f"{APP}/api/v1/ai/rag",
        data=json.dumps(
            {
                "query": question,
                "system": instructions,
                "bucket": "policy_docs",
                "top_k": 3,
                "stream": True,
                "explain": True,
            }
        ).encode(),
        headers={"content-type": "application/json"},
    )
    events, name, data, start = [], "message", [], time.time()
    with urllib.request.urlopen(req, timeout=300) as resp:
        for raw in resp:
            line = raw.decode().rstrip("\r\n")
            if line.startswith("event:"):
                name = line[6:].strip()
            elif line.startswith("data:"):
                data.append(line[5:].removeprefix(" "))
            elif not line:
                if data:
                    events.append((name, "\n".join(data), time.time() - start))
                name, data = "message", []
    return events


with urllib.request.urlopen(APP, timeout=10) as page:
    check(b"Policy chat" in page.read(), "the page loads")
with urllib.request.urlopen(f"{APP}/instructions.txt", timeout=10) as resp:
    instructions = resp.read().decode()

question = "What should I do if my laptop is stolen?"
print(f"\nAsking: {question}")
start = time.time()
req = urllib.request.Request(
    f"{APP}/api/v1/ai/search",
    data=json.dumps({"query": question, "bucket": "policy_docs", "top_k": 3}).encode(),
    headers={"content-type": "application/json"},
)
with urllib.request.urlopen(req, timeout=60) as resp:
    hits = [h["id"] for h in json.load(resp)["hits"]]
print(f"Passages found after {time.time() - start:.2f}s")
events = ask(question)
names = [e[0] for e in events]
passages = [json.loads(d) for n, d, _ in events if n == "context"]
deltas = [e for e in events if e[0] == "answer_delta"]
answer = "".join(d for _, d, _ in deltas)

check("error" not in names, "no error in the stream")
check(len(passages) == 3, "three passages found")
check([p["id"] for p in passages] == hits, "the answer uses the same passages the search shows")
check(
    bool(passages) and passages[0]["metadata"].get("file") == "POL-SEC-03.md",
    "the closest one is the lost or stolen devices policy",
)
scores = [p["score"] for p in passages]
check(scores == sorted(scores), "passages are ordered closest first")
check(
    bool(deltas) and names.index("answer_delta") > max(i for i, n in enumerate(names) if n == "context"),
    "all passages arrive before the answer starts",
)
check(len(deltas) > 5 and deltas[-1][2] - deltas[0][2] > 0.2, f"the answer streams in ({len(deltas)} pieces)")
check(any(w in answer.lower() for w in ("wipe", "okta", "device-loss")), "the answer uses the policy")
check("[0]" in answer, "the answer cites the policy as [0]")
cited = {int(n) for n in re.findall(r"\[(\d+)\]", answer)}
check(all(n < len(passages) for n in cited), "every citation points to a passage on screen")

explain = next((json.loads(d) for n, d, _ in events if n == "explain"), None)
stages = [s["name"] for s in explain["stages"]] if explain else []
check({"embed", "prompt", "llm"} <= set(stages), f"Explain lists the steps ({', '.join(stages)})")
check(bool(explain) and "remote-wipe" in (explain["prompt"] or ""), "Explain shows the exact prompt")
check(names[-1:] == ["done"], "the stream ends cleanly")
if deltas:
    print(f"\nFirst words after {deltas[0][2]:.1f}s, finished after {deltas[-1][2]:.1f}s:\n{answer}\n")

try:
    urllib.request.urlopen(f"{APP}/api/v1/admin/buckets", timeout=10)
    code = 200
except urllib.error.HTTPError as e:
    code = e.code
check(code == 404, "the database's admin API is not reachable from the page")

print("\nAll checks passed." if not failed else f"\n{failed} check(s) failed.")
sys.exit(bool(failed))
