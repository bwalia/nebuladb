# Policy RAG chat

Ask a plain question and get an answer written from your own documents, with the sources on screen.
This is the app version of the [RAG chat video](https://nebuladb.net/demos.html#rag-chat).

It runs entirely on your computer: no API key, no account, nothing to compile.

## Before you start

- Docker with Compose v2
- About 10 GB of free disk space
- About 6 GB of memory available to Docker

## Run it

**1. Start the app**

```bash
git clone https://github.com/bwalia/nebuladb.git
cd nebuladb/real-world-apps/policy-rag-chat
docker compose up -d
```

The first start downloads about 6 GB, so it can take a while. The command returns when the app is
ready. Later starts are quick.

**2. Open the page**

Go to <http://localhost:8088>.

**3. Ask the question from the video**

Click **What should I do if my laptop is stolen?**

- The three closest passages appear first. `POL-SEC-03`, lost or stolen devices, is at the top.
- The answer is then written word by word. Without a GPU this can take a minute or more. Click a number such as `[0]` to see its source.
- **How this answer was made** lists each step with its time. Open **The exact prompt** to see
  everything the model was given.

**4. Check that everything works**

```bash
docker compose run --rm test
```

It asks the same question and checks the passages, their order, the citations, the streaming and
the Explain output.

## Use your own documents

1. Put `.md` or `.txt` files in the `policies` folder. Delete the samples if you don't want them.
2. Load them:

   ```bash
   docker compose run --rm load-policies
   ```

3. Ask a question. There is no need to restart.

The loader makes the database match the folder, so a deleted file stops appearing in answers. Long
documents are split into passages of about 1,200 characters.

## How it works

```
 policies/*.md ──▶ load-policies ──▶ nebuladb ◀──▶ ollama
                                        ▲           nomic-embed-text: text to vectors
 browser ──▶ web (page + proxy) ────────┘           llama3.2:3b:      writes the answer
```

1. **Load.** Each document is split into passages. NebulaDB gets a vector for each passage and
   stores both.
2. **Find.** Your question becomes a vector too, and NebulaDB returns the three closest passages.
3. **Write.** Those passages are numbered into a prompt that tells the model to answer only from
   them and to cite them.
4. **Stream.** The page shows the passages first, then the answer as it is written.

The page makes two calls: `/api/v1/ai/search` to show the passages at once, then `/api/v1/ai/rag`,
which does steps 2 to 4 itself:

```bash
curl -N http://localhost:8088/api/v1/ai/rag -H 'content-type: application/json' \
  -d '{"query":"Who reviews a vendor NDA?","bucket":"policy_docs","top_k":3,"stream":true}'
```

| File | What it does |
|---|---|
| `docker-compose.yml` | All the services, with a comment on each |
| `policies/` | 12 sample policies from Northline, an invented company |
| `web/index.html` | The page, in plain HTML and JavaScript |
| `web/instructions.txt` | Extra guidance for the model, such as how to cite. Edit it and ask again |
| `nginx.conf` | Serves the page and exposes only search and answers |
| `scripts/` | The loader and the checks |

## Settings

Copy `.env.example` to `.env` to change these, then run `docker compose up -d` again.

| Setting | Default | Use it to |
|---|---|---|
| `APP_PORT` | `8088` | Move the page to another port |
| `CHAT_MODEL` | `llama3.2:3b` | Pick another Ollama model. Bigger ones answer better but need more memory |
| `OLLAMA_URL` | the Ollama in Docker | Use an Ollama you already run. On a Mac this is much faster, because Docker can't use its GPU |
| `OLLAMA_CPUS` | `0` (no limit) | Cap the CPU cores the Docker Ollama uses |

## Stop it

```bash
docker compose down      # stop, keep the models and data
docker compose down -v   # stop and delete them too
```

## If something goes wrong

| What you see | What to do |
|---|---|
| `port is already allocated` | Set `APP_PORT` in `.env` to a free port |
| The first start seems stuck | It is probably downloading. Watch it with `docker compose logs -f pull-models` |
| Answers are slow | Without a GPU the model runs on your processor. Try `CHAT_MODEL=llama3.2:1b`, or `OLLAMA_URL` on a Mac |
| An error in the page | Run `docker compose logs nebuladb ollama` |

## Before real use

This is a demo. The page has no sign-in and can only be opened from your own computer. Add
authentication before you share it or load confidential documents. A small model can
still misread a policy or cite the wrong passage, so check the source before acting on an answer.
