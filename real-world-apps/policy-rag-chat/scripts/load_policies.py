"""Load every .md and .txt file in /policies into NebulaDB.

The bucket is emptied first, so it always matches the folder: files you
delete disappear from the answers too.
"""
import json
import os
import pathlib
import sys
import urllib.error
import urllib.request

URL = os.environ["NEBULA_URL"]
BUCKET = "policy_docs"


def post(path, body):
    req = urllib.request.Request(
        f"{URL}/api/v1{path}",
        data=json.dumps(body).encode(),
        headers={"content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as e:
        sys.exit(f"{path} failed: HTTP {e.code} {e.read().decode(errors='replace')}")


docs = []
for path in sorted(pathlib.Path("/policies").iterdir()):
    if path.suffix.lower() not in {".md", ".txt"}:
        continue
    text = path.read_text(encoding="utf-8").strip().removeprefix("# ")
    if text:
        docs.append((path, text))
if not docs:
    sys.exit("No .md or .txt files with text in ./policies, so nothing was changed.")

post(f"/admin/bucket/{BUCKET}/empty", {})
for path, text in docs:
    # The full file name is the id, so handbook.md and handbook.txt can coexist.
    result = post(
        f"/bucket/{BUCKET}/document",
        {
            "doc_id": path.name,
            "text": text,
            "metadata": {"file": path.name, "title": text.splitlines()[0]},
        },
    )
    print(f"  {path.name}: {result['chunks']} passage(s)")
print(f"Loaded {len(docs)} documents.")
