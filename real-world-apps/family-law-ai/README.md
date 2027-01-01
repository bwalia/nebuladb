# Family Law AI

A case management dashboard for money cases on divorce in England and Wales. Live at
<https://demo.familylawai.app> (it asks for a password).

It is a prototype with invented cases. It is not legal advice, and a family lawyer has not checked its rules yet.

- **Dashboard:** what is overdue and due next across every case.
- **Each case:** court dates worked out from the hearing date, assets graded by evidence, bank statement checks,
  documents, a paginated court bundle, and a review pack for a solicitor or barrister.
- **Assistant:** searches the case and a small law library, runs the app's own checks, and answers with sources.
  Sentences that don't match a source are removed.

## How it fits together

```
browser -> this app (page, login, assistant) -> NebulaDB, already running (cases, documents, law library)
                                             -> Amazon Bedrock, London (Claude)
```

The app has no database of its own. It uses buckets starting `familylaw_app_` in the NebulaDB you point it at. The
browser never talks to NebulaDB or Bedrock. Each visitor gets a private copy of the sample cases, deleted when they
sign out or three days after they last use it.

## Run it on your computer

You need Node 24 and a running NebulaDB, for example `docker compose up -d` in the root of this repository.

```sh
npm ci && npm run build
NEBULA_URL=http://localhost:8080 DEMO_PASSWORD=demo SESSION_SECRET=anything INSECURE_COOKIE=1 \
BEDROCK_API_KEY=... PORT=8090 npm start
```

Open <http://localhost:8090>. `npm test` runs the tests and needs no database or key.

## Settings

| Name | What it does | Default |
|---|---|---|
| `NEBULA_URL`, `NEBULA_API_KEY` | The NebulaDB to use, and its key if it needs one | |
| `BUCKET_PREFIX` | Start of every bucket name | `familylaw_app` |
| `DEMO_PASSWORD`, `SESSION_SECRET` | The login, and the key that signs its cookie | |
| `BEDROCK_API_KEY`, `BEDROCK_REGION` | Amazon Bedrock | region `eu-west-2` |
| `PLAN_MODEL`, `ANSWER_MODEL` | The model that picks the steps, and the one that answers | Haiku 5.5, Opus 5.5 |
| `QUESTIONS_PER_DAY`, `QUESTIONS_PER_HOUR` | Limits for everyone together, and for one visitor | 200, 30 |
| `KEEP_DAYS` | Days a visitor's cases are kept | 3 |

## Deploy to k3s

Make the secret once. It is never in git.

```sh
kubectl create namespace family-law-ai
kubectl -n family-law-ai create secret generic family-law-ai \
  --from-literal=DEMO_PASSWORD="$(openssl rand -hex 8)" \
  --from-literal=SESSION_SECRET="$(openssl rand -hex 32)" \
  --from-file=BEDROCK_API_KEY=path/to/key
```

Build and push the image, set its tag in `k8s/kustomization.yaml`, then:

```sh
kubectl apply -k k8s
kubectl -n family-law-ai get secret family-law-ai -o jsonpath='{.data.DEMO_PASSWORD}' | base64 -d; echo
```

`NEBULA_URL` in `k8s/app.yaml` points at the `int` NebulaDB. To use another one, change it and the matching namespace
in the NetworkPolicy.

The public address is made by `.github/workflows/register-edge-vhost.yml` (target `familylawai`), from
`deploy/edge/wslproxy-server-familylawai.json`.
