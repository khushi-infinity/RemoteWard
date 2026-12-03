# RemoteWard — Scalable Data Processing Pipeline

**Assignment submission — event-driven ingestion & processing pipeline**

An upload API writes files to **Amazon S3**, publishes a pointer to **Amazon SQS**, a
queue-driven **worker** streams each object and analyses it, and results are served from
**Redis** in milliseconds. The API never waits for processing, so ingestion stays fast
during bursts. Everything runs locally with Docker Compose (LocalStack emulates S3/SQS)
and deploys to Kubernetes with the included manifests.

---

## Table of contents

1. [What you need before you start](#1-what-you-need-before-you-start)
2. [Folder contents](#2-folder-contents)
3. [Opening the project](#3-opening-the-project)
4. [Quick start — Docker Compose (recommended)](#4-quick-start--docker-compose-recommended)
5. [Walkthrough: watching the pipeline work](#5-walkthrough-watching-the-pipeline-work)
6. [Running the services without Docker](#6-running-the-services-without-docker)
7. [Running on Kubernetes (minikube / kind)](#7-running-on-kubernetes-minikube--kind)
8. [Running against real AWS](#8-running-against-real-aws)
9. [API reference](#9-api-reference)
10. [Queue message contract and Redis keys](#10-queue-message-contract-and-redis-keys)
11. [How the pipeline works](#11-how-the-pipeline-works)
12. [Reliability and scaling decisions](#12-reliability-and-scaling-decisions)
13. [Tests](#13-tests)
14. [Configuration reference](#14-configuration-reference)
15. [Troubleshooting](#15-troubleshooting)
16. [Demo video script](#16-demo-video-script-25-minutes)
17. [Assignment requirements checklist](#17-assignment-requirements-checklist)
18. [Submission checklist](#18-submission-checklist)
19. [Trade-offs and next steps](#19-trade-offs-and-next-steps)
20. [Screenshots](#20-screenshots)

---

## 1. What you need before you start

| Tool | Version | Needed for | Check |
| --- | --- | --- | --- |
| Docker Desktop (or Docker Engine + Compose v2) | Docker 24+, Compose v2 | Local S3/SQS, Redis, API and worker containers | `docker --version`, `docker compose version` |
| Node.js | 20 or 22 LTS | Running services directly, tests, helper scripts | `node -v` |
| npm | 10+ | Installing dependencies | `npm -v` |
| make | any (macOS/Linux built-in) | Short commands (`make up`, `make smoke`); optional | `make --version` |
| kubectl | 1.28+ | Kubernetes part of the assignment | `kubectl version --client` |
| minikube **or** kind | current | A local Kubernetes cluster | `minikube version` / `kind version` |

Notes:

- **Windows:** run everything in **Git Bash** or WSL, not `cmd.exe`.
- **Docker Desktop must be running** (whale icon steady) before any `docker`/`make up`
  command. Verify with `docker info` — it must print a `Server Version`, not an error.
- No AWS account is required. LocalStack provides S3 and SQS locally.
- Ports used: **3000** (API), **4566** (LocalStack), **6379** (Redis), **3001** (worker
  health). Stop anything already bound to them (see [Troubleshooting](#15-troubleshooting)).
- You do **not** need `make`; every `make` target below is shown with its raw command too.

---

## 2. Folder contents

```
assignment123/
├── api/                          Ingestion API (Express 5, ESM)
│   ├── src/
│   │   ├── index.js              entrypoint: wiring + graceful shutdown
│   │   ├── app.js                app factory (dependencies injected, testable)
│   │   ├── config.js             all env vars + defaults
│   │   ├── clients.js            S3/SQS/Redis clients, readiness check
│   │   ├── errors.js             HttpError + multer error translation
│   │   ├── middleware/
│   │   │   ├── request-context.js  x-request-id + access logs
│   │   │   └── rate-limit.js       Redis fixed-window limiter (fail-open)
│   │   ├── routes/
│   │   │   ├── files.js          POST /api/v1/files
│   │   │   └── jobs.js           GET  /api/v1/jobs[/:jobId]
│   │   └── services/
│   │       ├── uploader.js       multer-s3 streaming upload (+ abort fix)
│   │       ├── queue.js          SQS publisher
│   │       └── job-store.js      Redis read model
│   └── test/                     8 API tests (node:test)
├── worker/                       Processing microservice
│   ├── src/
│   │   ├── index.js              entrypoint: loop + health server + shutdown
│   │   ├── worker.js             poll loop, retries, DLQ, concurrency
│   │   ├── analyzer.js           streaming sha256 + text statistics
│   │   ├── processor.js          S3 GetObject + analysis + error classification
│   │   ├── result-store.js       Redis status/result writes
│   │   ├── health.js             /healthz /readyz /stats
│   │   ├── config.js             env vars + defaults
│   │   └── redis.js              Redis client
│   └── test/                     11 worker tests
├── packages/shared/              Contract shared by both services
│   ├── protocol.js               message schema/validation, Redis keys, statuses
│   ├── logger.js                 dependency-free JSON logger
│   └── env.js                    typed env helpers
├── docker/
│   ├── api.Dockerfile            multi-stage-ish Node 22 Alpine image
│   └── worker.Dockerfile
├── infra/localstack/init-aws.sh  creates bucket + queue + DLQ on startup
├── k8s/                          namespace, configmap, secret template, redis,
│                                 api, worker, HPAs, KEDA ScaledObject, kustomization
├── scripts/
│   ├── smoke-test.sh             upload → poll → print result
│   └── load-test.sh              N parallel uploads
├── docker-compose.yml            LocalStack + Redis + API + 2 workers
├── Makefile                      shorthand commands
├── .env.example                  env template for non-Docker runs
├── .dockerignore / .gitignore
├── package.json                  npm workspaces root
├── package-lock.json             lockfile (reproducible installs)
└── README.md                     this file
```

`node_modules/` is intentionally **not** included. Run `npm install` once (Section 4.2 or 6)
to create it; the Docker images install their own dependencies during build.

---

## 3. Opening the project

You only need a terminal and a text editor.

### 3.1 Open a terminal in the folder

```bash
cd ~/Desktop/assignment123
ls
```

Expected: `Makefile  README.md  api  docker  docker-compose.yml  infra  k8s  package.json  packages  scripts  worker`

### 3.2 Open it in VS Code (optional)

```bash
code ~/Desktop/assignment123          # if the `code` command is installed
# or: open -a "Visual Studio Code" ~/Desktop/assignment123
```

Recommended extensions: **ESLint**, **Docker**, **Kubernetes**, **YAML**.

### 3.3 Open it on GitHub later (optional)

The folder is a normal Node/JS project and can be pushed as-is:

```bash
cd ~/Desktop/assignment123
git init
git add .
git commit -m "RemoteWard scalable data pipeline"
git branch -M main
git remote add origin https://github.com/<your-user>/<your-repo>.git
git push -u origin main
```

`.gitignore` already excludes `node_modules`, `.env` and logs.

---

## 4. Quick start — Docker Compose (recommended)

This runs the complete pipeline locally: S3 + SQS (LocalStack), Redis, the API and
**two** worker replicas.

### 4.1 Start Docker Desktop

macOS: open **Docker Desktop** from Applications and wait until the whale icon is steady.
Confirm the daemon is reachable:

```bash
docker info --format '{{.ServerVersion}}'
```

If this prints an error like `failed to connect to the docker API`, Docker is not running
yet — start it and retry.

### 4.2 (Optional) install Node dependencies

Only needed for the tests or for running services outside Docker:

```bash
cd ~/Desktop/assignment123
npm install
```

### 4.3 Build and start everything

```bash
cd ~/Desktop/assignment123
docker compose up --build -d
# same thing: make up
```

First build takes ~1–3 minutes (image pulls + `npm ci`). What starts:

| Container | Purpose | Port |
| --- | --- | --- |
| `localstack` | S3 bucket `remoteward-uploads`, queue `remoteward-processing`, DLQ | 4566 |
| `redis` | result cache + rate-limit counters | 6379 |
| `api` | ingestion + jobs API | 3000 |
| `worker` (×2) | SQS consumers | 3001 internal |

### 4.4 Wait for healthy containers

```bash
docker compose ps
# same thing: make ps
```

Wait until `api`, `redis` and `localstack` show `healthy` and a `worker` shows `Up`
(about 20–40 seconds on first run; LocalStack needs a moment to create the bucket/queue).

Watch the logs of the whole stack:

```bash
docker compose logs -f --tail=100
# or just the services you care about: make logs
```

Useful log lines to expect:

```json
{"level":"info","service":"ingest-api","msg":"listening","port":3000,...}
{"level":"info","service":"worker","msg":"worker_started","workerId":"...","concurrency":4}
```

### 4.5 Verify the end-to-end flow

```bash
bash scripts/smoke-test.sh
# same thing: make smoke
```

The script creates a sample file, uploads it, polls the job and prints the processed
result. Success looks like:

```
==> POST http://localhost:3000/api/v1/files
{"jobId":"6f1c...","status":"queued",...}
==> polling http://localhost:3000/api/v1/jobs/6f1c...
[1] status=processing
[2] status=completed
{ "jobId": "...", "status": "completed", "result": { "bytes": 141, "sha256": "...",
  "contentKind": "text", "text": { "lines": 3, "words": 21, "topWords": [...] } } }
```

Usually the job is already `completed` on the first poll.

### 4.6 Stop / reset

```bash
docker compose down          # stop containers, keep LocalStack data
docker compose down -v       # stop and delete volumes (fresh bucket + queue next time)
# same thing: make down
```

Scale workers up or down (throughput demo):

```bash
docker compose up --scale worker=5 -d
docker compose ps
```

---

## 5. Walkthrough: watching the pipeline work

### 5.1 Upload a file

```bash
curl -i -F "file=@README.md" http://localhost:3000/api/v1/files
```

Expected:

```http
HTTP/1.1 202 Accepted
Location: /api/v1/jobs/2b0f6e8e-...
x-request-id: 5d1c...
RateLimit-Limit: 120
RateLimit-Remaining: 119
RateLimit-Reset: 60

{"jobId":"2b0f6e8e-...","status":"queued","bucket":"remoteward-uploads",
 "key":"uploads/2026/12/03/2b0f6e8e-.../README.md","sizeBytes":18422,
 "messageId":"...","statusUrl":"/api/v1/jobs/2b0f6e8e-..."}
```

The `202` arrives immediately; the response body contains the pointer, not the analysis.

### 5.2 Read the processed result

```bash
curl -s http://localhost:3000/api/v1/jobs/<jobId> | python3 -m json.tool
# or: curl -s ... | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>console.log(JSON.stringify(JSON.parse(s),null,2)))"
```

The `status` moves `queued → processing → completed` and `result` holds sha256 + text
statistics. `processingMs` shows how long the worker spent.

### 5.3 See the worker do the work

```bash
docker compose logs worker | tail -5
```

```json
{"level":"info","service":"worker","msg":"job_processed","jobId":"2b0f...",
 "bytes":18422,"contentKind":"text","processingMs":4,"receiveCount":1}
```

### 5.4 Inspect the raw AWS resources (LocalStack)

```bash
# objects in the bucket
docker compose exec localstack awslocal s3 ls s3://remoteward-uploads --recursive

# queue depth (ApproximateNumberOfMessages, ...NotVisible for in-flight)
docker compose exec localstack awslocal sqs get-queue-attributes \
  --queue-url http://localhost:4566/000000000000/remoteward-processing \
  --attribute-names All | head -30

# dead-letter queue
docker compose exec localstack awslocal sqs get-queue-attributes \
  --queue-url http://localhost:4566/000000000000/remoteward-processing-dlq \
  --attribute-names ApproximateNumberOfMessages
```

### 5.5 List recent jobs

```bash
curl -s "http://localhost:3000/api/v1/jobs?limit=10" | python3 -m json.tool
```

### 5.6 Load test (high-volume ingestion)

```bash
bash scripts/load-test.sh 100 10      # 100 files, 10 concurrent uploads
# or: make load N=100
```

It prints a status-code histogram (`HTTP 202` for all) and elapsed time, then suggests the
jobs endpoint. While it runs, `docker compose logs -f worker` shows the consumers working
in parallel.

### 5.7 Rate limiting

```bash
for i in $(seq 1 130); do
  curl -s -o /dev/null -w "%{http_code}\n" -F "file=@README.md" \
    http://localhost:3000/api/v1/files
done | sort | uniq -c
```

With the Compose default (`RATE_LIMIT_MAX=120`), the first 120 return `202` and the rest
`429`. Check the headers on a rejected request:

```bash
curl -i -F "file=@README.md" http://localhost:3000/api/v1/files | head -12
# Retry-After: <seconds until the window resets>
```

Reset the counter between runs: `docker compose exec redis redis-cli --scan --pattern 'ratelimit:*' | xargs -r docker compose exec -T redis redis-cli del`
(or simply `docker compose restart redis`).

### 5.8 Health and readiness

```bash
curl -s http://localhost:3000/healthz
curl -s http://localhost:3000/readyz     # checks Redis + S3 bucket
```

---

## 6. Running the services without Docker

Useful for debugging with a debugger or `node --watch`. You still need **Redis** and
**S3/SQS**. Two options:

### 6.1 LocalStack + Redis in Docker, services on the host

```bash
cd ~/Desktop/assignment123
docker compose up -d localstack redis        # only the dependencies

cp .env.example .env                          # AWS_ENDPOINT_URL points at localhost:4566
set -a && source .env && set +a

npm install
npm run dev:api       # terminal 1  → http://127.0.0.1:3000
npm run dev:worker    # terminal 2
```

Or without npm scripts:

```bash
node api/src/index.js
node worker/src/index.js
```

`HOST` defaults to `127.0.0.1` for local runs (the containers set `0.0.0.0`).

### 6.2 Real AWS from your machine

Put real credentials in `.env` (never commit it), remove/blank `AWS_ENDPOINT_URL`, create
the bucket and queues, then run the two commands above. See [Section 8](#8-running-against-real-aws).

---

## 7. Running on Kubernetes (minikube / kind)

The worker is the containerized service required by the assignment; the API, Redis and
manifests are included so the whole pipeline runs in-cluster.

### 7.1 Build and load the images

**minikube**

```bash
cd ~/Desktop/assignment123
minikube start
eval "$(minikube docker-env)"        # build straight into the cluster's daemon

docker build -f docker/api.Dockerfile    -t remoteward/ingest-api:1.0.0 .
docker build -f docker/worker.Dockerfile -t remoteward/worker:1.0.0 .
```

**kind**

```bash
cd ~/Desktop/assignment123
kind create cluster --name remoteward

docker build -f docker/api.Dockerfile    -t remoteward/ingest-api:1.0.0 .
docker build -f docker/worker.Dockerfile -t remoteward/worker:1.0.0 .
kind load docker-image remoteward/ingest-api:1.0.0 remoteward/worker:1.0.0 --name remoteward
```

### 7.2 Point the manifests at your bucket and queue

Edit `k8s/configmap.yaml`:

```yaml
S3_BUCKET: remoteward-uploads
SQS_QUEUE_URL: https://sqs.us-east-1.amazonaws.com/<account-id>/remoteward-processing
```

Leave `AWS_ENDPOINT_URL` unset for real AWS. If you want LocalStack inside the cluster,
add `AWS_ENDPOINT_URL: http://localstack.default.svc.cluster.local:4566` (and run
LocalStack in the cluster or expose it via a Service).

### 7.3 Create the namespace and credentials secret

```bash
kubectl apply -f k8s/namespace.yaml

kubectl -n remoteward create secret generic aws-credentials \
  --from-literal=AWS_ACCESS_KEY_ID=... \
  --from-literal=AWS_SECRET_ACCESS_KEY=...
```

`k8s/secret.example.yaml` is a template and is deliberately **not** applied by kustomize.
On EKS, prefer IRSA and drop the secret (see the comments in the file).

### 7.4 Deploy

```bash
kubectl apply -k k8s          # or: make k8s-deploy
kubectl -n remoteward get pods -w
```

Expected: `redis-*` 1/1, `ingest-api-*` 2/2, `worker-*` 2/2.

### 7.5 Reach the API and run the smoke test

```bash
kubectl -n remoteward port-forward svc/ingest-api 3000:80
# in a second terminal:
API_URL=http://localhost:3000 bash scripts/smoke-test.sh
```

### 7.6 Inspect the deployment

```bash
kubectl -n remoteward get deploy,svc,hpa
kubectl -n remoteward logs deploy/worker --tail=50
kubectl -n remoteward describe pod -l app=worker       # probes, events
kubectl -n remoteward exec deploy/redis -- redis-cli KEYS 'job:*' | head
```

### 7.7 Test the worker's retry/DLQ path (optional)

```bash
# Stop the workers, queue a few jobs, then watch the backlog grow.
kubectl -n remoteward scale deploy/worker --replicas=0
curl -F "file=@README.md" http://localhost:3000/api/v1/files    # port-forward still open
kubectl -n remoteward scale deploy/worker --replicas=2
```

If a message keeps failing, after 3 receives the queue's redrive policy moves it to
`remoteward-processing-dlq` and the job is marked `failed`.

### 7.8 Autoscaling

`k8s/hpa.yaml` scales the API (2→10) and the worker (2→12) on CPU. For queue-depth
scaling install KEDA and apply `k8s/worker-keda-scaledobject.yaml` (remove the worker HPA
first, as noted in the file):

```bash
helm repo add kedacore https://kedacore.github.io/charts
helm install keda kedacore/keda -n keda --create-namespace
kubectl apply -f k8s/worker-keda-scaledobject.yaml
```

### 7.9 Clean up

```bash
kubectl delete -k k8s           # or: make k8s-delete
kubectl delete namespace remoteward
minikube stop                   # or: kind delete cluster --name remoteward
```

---

## 8. Running against real AWS

1. **S3** — create a bucket in your region (block public access on):

   ```bash
   aws s3 mb s3://remoteward-uploads --region us-east-1
   ```

2. **SQS** — create the DLQ, read its ARN, then create the main queue with a redrive
   policy matching the worker's `WORKER_MAX_RECEIVE_COUNT`:

   ```bash
   aws sqs create-queue --queue-name remoteward-processing-dlq

   DLQ_ARN=$(aws sqs get-queue-attributes \
     --queue-url https://sqs.us-east-1.amazonaws.com/<account-id>/remoteward-processing-dlq \
     --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

   aws sqs create-queue --queue-name remoteward-processing --attributes "{
     \"VisibilityTimeout\":\"60\",
     \"MessageRetentionPeriod\":\"86400\",
     \"ReceiveMessageWaitTimeSeconds\":\"20\",
     \"RedrivePolicy\":\"{\\\"deadLetterTargetArn\\\":\\\"$DLQ_ARN\\\",\\\"maxReceiveCount\\\":\\\"3\\\"}\"
   }"
   ```

   The same setup is automated for LocalStack in `infra/localstack/init-aws.sh`.

3. **Redis** — use ElastiCache (or any reachable Redis) and set `REDIS_URL` with TLS if
   required (`rediss://...`).

4. **IAM** — the services need:

   | Service | Permissions |
   | --- | --- |
   | API | `s3:PutObject` on `arn:aws:s3:::remoteward-uploads/uploads/*`, `sqs:SendMessage` on the queue |
   | Worker | `s3:GetObject` on the same prefix, `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` on the queue |

5. **Configure and run** — copy `.env.example` to `.env`, set `AWS_REGION`, `S3_BUCKET`,
   `SQS_QUEUE_URL`, `REDIS_URL` and credentials (or leave credentials to the default
   provider chain / instance role), then:

   ```bash
   npm run dev:api & npm run dev:worker
   ```

   In Kubernetes, put the non-secret values in `k8s/configmap.yaml` and use IRSA instead
   of static keys.

---

## 9. API reference

Base URL locally: `http://localhost:3000`. All responses are JSON and include
`x-request-id`. Errors use one envelope:

```json
{ "error": { "code": "FILE_TOO_LARGE", "message": "…", "requestId": "…" } }
```

### `POST /api/v1/files`

Ingest one file. `multipart/form-data`, field name **`file`** (exactly one file).

| Input | Rules |
| --- | --- |
| Field name | `file` (anything else → `400 UNEXPECTED_FILE`) |
| Max size | `MAX_UPLOAD_BYTES`, default 50 MB (→ `413 FILE_TOO_LARGE`) |
| Content type | any; the declared type is stored as object metadata |
| Rate limit | `RATE_LIMIT_MAX` per `RATE_LIMIT_WINDOW_SECONDS` per IP (→ `429 RATE_LIMITED`) |

`202 Accepted` body:

```json
{
  "jobId": "3f6a1c1e-6a55-4c5f-9e4f-2a1b7d8c9e01",
  "status": "queued",
  "bucket": "remoteward-uploads",
  "key": "uploads/2026/12/03/3f6a1c1e-…/data.csv",
  "sizeBytes": 20480,
  "messageId": "b1f0c2…",
  "statusUrl": "/api/v1/jobs/3f6a1c1e-…"
}
```

Headers: `Location: /api/v1/jobs/<jobId>`, `RateLimit-Limit/Remaining/Reset`.
The object key is date-partitioned (`uploads/YYYY/MM/DD/<jobId>/<sanitised-name>`) so
lifecycle policies and listings stay cheap.

### `GET /api/v1/jobs/:jobId`

`jobId` must be a UUID (`400 INVALID_JOB_ID` otherwise); unknown/expired → `404 JOB_NOT_FOUND`.

```json
{
  "jobId": "3f6a1c1e-…",
  "status": "completed",
  "attempts": 1,
  "file": { "bucket": "remoteward-uploads", "key": "uploads/…", "originalName": "data.csv",
            "contentType": "text/csv", "sizeBytes": 20480 },
  "timestamps": { "uploadedAt": "…", "queuedAt": "…", "startedAt": "…",
                  "processedAt": "…", "failedAt": null },
  "error": null,
  "result": {
    "schemaVersion": 1, "jobId": "…", "bucket": "…", "key": "…",
    "originalName": "data.csv", "contentType": "text/csv", "etag": "\"…\"",
    "bytes": 20480, "sha256": "9f2b…",
    "contentKind": "text",
    "text": { "characters": 20480, "lines": 512, "words": 4096,
              "uniqueWords": 812, "uniqueWordsTruncated": false,
              "topWords": [{ "word": "revenue", "count": 120 }] },
    "processedAt": "…", "processingMs": 6
  }
}
```

`status` values: `queued` → `processing` → `completed`, or `retrying` → `failed`.
`contentKind` is detected from the bytes (control-character ratio), so a `.txt` upload
that is actually binary is handled correctly. Binary payloads return `text: null`.
`Cache-Control: no-store` is set because results are per-job.

### `GET /api/v1/jobs?limit=20`

Most recent jobs, newest first. `limit` is clamped to 1–100.

```json
{ "jobs": [ { "jobId": "…", "status": "completed", "originalName": "data.csv",
              "sizeBytes": 20480, "uploadedAt": "…", "processedAt": "…",
              "failedAt": null, "error": null } ], "count": 1 }
```

### `GET /healthz`

Liveness only — no dependencies touched:

```json
{ "status": "ok", "service": "ingest-api", "uptimeSeconds": 42 }
```

### `GET /readyz`

Readiness: pings Redis and issues `HeadBucket` on the S3 bucket. `200` when everything
answers, `503` with per-check detail otherwise:

```json
{ "status": "ready", "checks": { "redis": "ok", "storage": "ok" } }
```

### Worker health (port 3001)

`GET /healthz` (liveness), `GET /readyz` (recent successful SQS poll), `GET /stats`
(in-flight count, processed/failed totals, last error). Kubernetes probes use these.

### Error codes

| HTTP | Code | When |
| --- | --- | --- |
| 400 | `FILE_REQUIRED` | no file part |
| 400 | `UNEXPECTED_FILE` | wrong field name / more than one file |
| 400 | `INVALID_JOB_ID` | not a UUID |
| 404 | `JOB_NOT_FOUND` | unknown or expired job |
| 404 | `NOT_FOUND` | unknown route |
| 413 | `FILE_TOO_LARGE` | upload exceeds `MAX_UPLOAD_BYTES` |
| 429 | `RATE_LIMITED` | per-IP limit exceeded (`Retry-After` header) |
| 503 | `QUEUE_UNAVAILABLE` | SQS publish failed; file is stored, retry the upload |
| 500 | `INTERNAL_ERROR` | unexpected failure (details in logs, keyed by `requestId`) |

---

## 10. Queue message contract and Redis keys

Every SQS message is a small JSON pointer (never the file itself):

```json
{
  "schemaVersion": 1,
  "jobId": "3f6a1c1e-…",
  "bucket": "remoteward-uploads",
  "key": "uploads/2026/12/03/3f6a1c1e-…/data.csv",
  "originalName": "data.csv",
  "contentType": "text/csv",
  "sizeBytes": 20480,
  "uploadedAt": "2026-12-03T10:00:00.000Z",
  "requestedBy": "203.0.113.7"
}
```

`parseJobMessage` rejects unknown `schemaVersion` values and missing `jobId`/`bucket`/`key`,
which is how the worker decides a message is malformed.

Queue settings (`infra/localstack/init-aws.sh` and the AWS commands in Section 8):

| Setting | Value | Why |
| --- | --- | --- |
| Visibility timeout | 60 s | one worker owns a message while analysing it |
| Receive message wait | 20 s (long polling) | fewer empty receives, lower cost/latency |
| Redrive `maxReceiveCount` | 3 | messages land in the DLQ instead of looping |
| Message retention | 24 h | enough time to replay after an outage |
| Queue type | standard | at-least-once is handled idempotently |

Redis layout (namespaced, all keyed by `jobId`):

| Key | Type | TTL | Written by |
| --- | --- | --- | --- |
| `job:<jobId>` | hash (status, file metadata, timestamps, error) | 24 h | API on upload, worker on each transition |
| `result:<jobId>` | JSON string (analysis payload) | 24 h | worker on success |
| `jobs:recent` | sorted set of job ids, trimmed to 200 | — | API + worker |
| `ratelimit:<ip>` | counter | window | API |

---

## 11. How the pipeline works

### Upload lifecycle

1. `POST /api/v1/files` → request id assigned, `jobId` (UUID) generated.
2. `multer-s3` streams the multipart part directly into S3. Nothing is buffered in memory
   or written to disk; the size limit is enforced mid-stream.
3. The API publishes the metadata to SQS and returns `202` with the `jobId`.
4. The job is written to Redis so `GET /api/v1/jobs/:id` answers immediately with
   `queued` (a failed cache write is logged and tolerated — the worker recreates it).

### Processing lifecycle

1. Each worker long-polls SQS (up to 10 messages, 20 s wait) with bounded local
   concurrency (`WORKER_CONCURRENCY`).
2. For each message: mark `processing` in Redis → `GetObject` from S3 → stream the body
   once, computing sha256, byte/line/word counts, unique words and the top 10 words in
   O(1) memory.
3. Persist `result:<jobId>` and flip the job hash to `completed`, then delete the message.
4. On failure: log, mark `retrying`, leave the message queued. SQS redelivers after the
   visibility timeout; after 3 receives the redrive policy parks it in the DLQ and the job
   becomes `failed`.

### Processing logic (what "analysis" means)

| Output | Meaning |
| --- | --- |
| `sha256` | content checksum computed while streaming (dedupe/integrity) |
| `bytes` | exact object size as read from S3 |
| `contentKind` | `text` or `binary`, decided by the ratio of control characters (>15% = binary) |
| `text.lines` / `characters` | newline count (+1 for an unterminated last line) / decoded characters |
| `text.words` / `uniqueWords` | whitespace-delimited tokens, case-folded, punctuation trimmed |
| `text.topWords` | top 10 `{word, count}` pairs |
| `processingMs` | wall time spent inside the worker |

Words split across chunk boundaries are re-joined, and the frequency map is capped at
50k unique words (with `uniqueWordsTruncated: true`) so a pathological file cannot grow
worker memory without bound.

---

## 12. Reliability and scaling decisions

- **Async by design** — the request path only does an S3 write plus an SQS publish;
  processing cost never shows up in upload latency.
- **Streaming everywhere** — upload and analysis both stream, so a 2 GB object costs the
  same memory as a 2 KB one.
- **At-least-once delivery** — a message is deleted only after the result is stored.
  Writes are keyed by `jobId`, so a redelivery overwrites instead of duplicating.
- **Poison messages** — DLQ after 3 receives; permanent errors (object deleted, access
  denied) fail fast instead of retrying; malformed bodies are dropped with a log line.
- **Rate limiting** — one atomic Lua `INCR`+`EXPIRE` shared by all API replicas. It
  **fails open** if Redis is down: rate limiting protects capacity, it is not an
  authorization boundary, so a Redis outage must not stop ingestion.
- **Cache, not archive** — results have a 24 h TTL; S3 remains the durable input store.
  An evicted entry returns `404`, never corrupt data.
- **Stateless replicas** — safe to scale horizontally and roll; both services drain on
  `SIGTERM` (API closes its listener and waits for in-flight requests, worker finishes
  in-flight jobs up to a deadline).
- **Probes that mean something** — `/healthz` never touches dependencies; `/readyz`
  checks Redis + S3 (API) or recent polling (worker), so a broken pod leaves rotation.
- **Autoscaling** — API on CPU; worker on SQS backlog with KEDA (queue depth is the
  honest signal for an I/O-bound consumer), with CPU HPA as the fallback.
- **Observability** — structured JSON logs with `requestId`/`jobId` correlation, status
  transitions, `processingMs`, receive counts, and worker `/stats`.

### A real bug found and fixed

`multer-s3@3.0.1` implements its abort cleanup as `s3.send(command, callback)`. AWS SDK v3
ignores callbacks, so the callback never fires and an aborted upload (size limit, client
disconnect) hangs the request forever. `api/src/services/uploader.js` replaces
`storage._removeFile` with a promise-based `DeleteObjectCommand`; the `413` test covers it.

---

## 13. Tests

```bash
cd ~/Desktop/assignment123
npm install     # once
npm test
```

19 tests, no Docker, AWS or Redis required (all boundaries are injected fakes):

| File | Coverage |
| --- | --- |
| `api/test/app.test.js` | real Express router + real multipart parsing + the real `multer-s3` upload path with S3 transport stubbed: 202 contract, object key layout, SQS publish, 400/413/404/invalid-id, list clamping, health/readiness, unknown route |
| `api/test/rate-limit.test.js` | headers, 429 after the limit, fail-open when Redis errors |
| `worker/test/analyzer.test.js` | sha256, line/word counts, chunk-boundary words, empty object, binary detection, top-N cap |
| `worker/test/worker.test.js` | success + ack, transient failure (message kept), permanent failure (ack + failed), exhausted retries (kept for DLQ), malformed message, loop start/stop |

Run one workspace only:

```bash
npm test --workspace @remoteward/ingest-api
npm test --workspace @remoteward/worker
```

Not covered by automated tests: the Docker Compose stack, LocalStack bucket/queue setup,
and real AWS/Kubernetes behaviour — use `scripts/smoke-test.sh` for those.

---

## 14. Configuration reference

### API (`api/`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `HOST` | `127.0.0.1` (`0.0.0.0` in containers) | bind address |
| `PORT` | `3000` | HTTP port |
| `AWS_REGION` | `us-east-1` | S3/SQS region |
| `AWS_ENDPOINT_URL` | *(empty)* | set to `http://…:4566` for LocalStack |
| `S3_BUCKET` | **required** | uploads bucket |
| `SQS_QUEUE_URL` | **required** | processing queue |
| `REDIS_URL` | `redis://127.0.0.1:6379` | cache + rate limiter |
| `S3_UPLOAD_PREFIX` | `uploads` | key prefix |
| `MAX_UPLOAD_BYTES` | `52428800` (50 MB) | upload limit |
| `RATE_LIMIT_MAX` | `60` (`120` in Compose/k8s) | requests per window per IP |
| `RATE_LIMIT_WINDOW_SECONDS` | `60` | window length |
| `RESULT_TTL_SECONDS` | `86400` | Redis TTL for job/result keys |
| `TRUST_PROXY` | `false` | honor `X-Forwarded-For` (set true behind LBs) |
| `CORS_ORIGIN` | `*` | allowed CORS origin |
| `LOG_LEVEL` | `info` | `debug`/`info`/`warn`/`error`/`silent` |

### Worker (`worker/`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `AWS_REGION` / `AWS_ENDPOINT_URL` | as above | S3/SQS |
| `S3_BUCKET` / `SQS_QUEUE_URL` | **required** | source bucket + queue |
| `REDIS_URL` | `redis://127.0.0.1:6379` | result store |
| `WORKER_CONCURRENCY` | `4` | messages processed at once per pod |
| `SQS_MAX_MESSAGES` | `10` | messages per receive (max 10) |
| `SQS_WAIT_SECONDS` | `20` | long-poll wait (0–20) |
| `WORKER_MAX_RECEIVE_COUNT` | `3` | must match the queue's redrive policy |
| `WORKER_VISIBILITY_TIMEOUT_SECONDS` | `60` | per-receive visibility timeout |
| `WORKER_TOP_WORDS` | `10` | top-word list length |
| `WORKER_HEALTH_PORT` | `3001` | health/stats port |
| `WORKER_SHUTDOWN_TIMEOUT_MS` | `25000` | drain deadline on SIGTERM |
| `RESULT_TTL_SECONDS` | `86400` | Redis TTL |
| `WORKER_ID` | hostname-pid | appears in logs |

---

## 15. Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `failed to connect to the docker API` | Docker Desktop not running | start Docker Desktop, wait for the whale, `docker info` |
| `port is already allocated` on 3000/6379/4566 | another process/local stack | `lsof -nP -iTCP:3000 -sTCP:LISTEN` then stop it, or change the host port in `docker-compose.yml` |
| API logs `Missing required environment variable: S3_BUCKET` | running outside Compose without `.env` | `cp .env.example .env; set -a; source .env; set +a` |
| Upload returns `503 QUEUE_UNAVAILABLE` | SQS not reachable / queue missing | `docker compose ps localstack`, then `docker compose logs localstack`; re-run `docker compose up` so the init script recreates the queue |
| `/readyz` returns 503 with `storage: unavailable` | bucket missing or wrong credentials/endpoint | `docker compose exec localstack awslocal s3 ls`; check `S3_BUCKET`, `AWS_ENDPOINT_URL` |
| Job stays `queued` forever | no worker consuming, or wrong queue URL | `docker compose logs worker`; check `SQS_QUEUE_URL` matches the created queue |
| Worker logs `receive_failed` repeatedly | SQS endpoint/credentials wrong, or LocalStack still starting | wait for LocalStack `healthy`, check `AWS_ENDPOINT_URL` from inside the network |
| Every request returns `429` | rate limit hit in this window | wait for `Retry-After`, raise `RATE_LIMIT_MAX`, or flush `ratelimit:*` keys |
| `Job failed` with `NoSuchKey` | object was removed from the bucket | expected permanent-failure path; re-upload the file |
| `kubectl` pods `ImagePullBackOff` | image not built into the cluster | rebuild with `minikube docker-env` active, or `kind load docker-image …`, keep `imagePullPolicy: IfNotPresent` |
| Pods `CrashLoopBackOff` with `secret "aws-credentials" not found` | secret not created | run the `kubectl create secret` command (Section 7.3) |
| Worker pod never becomes ready | SQS unreachable from the cluster | check the ConfigMap `SQS_QUEUE_URL`, network policy, and `kubectl logs` |
| `npm test` cannot find modules | dependencies not installed | `npm install` in the repo root (workspaces) |
| Tests hang on this machine | leftover `node --test` process | `pkill -f "node --test"` (only if you started it) |

Useful diagnostics:

```bash
docker compose ps
docker compose logs --tail=100 api worker redis localstack
curl -s localhost:3000/readyz | python3 -m json.tool
docker compose exec redis redis-cli --scan --pattern 'job:*' | head
docker compose exec localstack awslocal sqs list-queues
```

---

## 16. Demo video script (2–5 minutes)

| Time | Shot | Say / do |
| --- | --- | --- |
| 0:00 | Terminal in the folder | "This is an event-driven pipeline: Express API → S3 → SQS → worker → Redis. It runs fully locally with LocalStack." |
| 0:20 | `docker compose ps` | Show LocalStack, Redis, API and two workers healthy. |
| 0:35 | `docker compose logs worker \| tail` | Point out `worker_started` with concurrency, two worker ids. |
| 0:45 | `curl -i -F "file=@README.md" localhost:3000/api/v1/files` | "202 immediately, with a jobId and the S3 key — no processing on the request path." |
| 1:10 | `docker compose logs worker \| tail -3` | Show `job_processed` for that jobId with bytes and `processingMs`. |
| 1:25 | `curl -s .../api/v1/jobs/<id>` | Show `completed`, sha256, lines/words/top words. |
| 1:50 | `make load N=100` | 100 parallel uploads, all 202; show the timing and the jobs list. |
| 2:20 | rate-limit loop | Show `429` plus `RateLimit-*` / `Retry-After` headers. |
| 2:40 | `docker compose exec localstack awslocal s3 ls …` | Objects are date-partitioned in S3; queue depth is visible too. |
| 3:00 | `kubectl -n remoteward get pods,hpa` | Worker runs in Kubernetes (2+ replicas, probes, HPA/KEDA for queue depth). |
| 3:30 | `code api/src/worker.js` (or `worker/src/worker.js`) | Walk through ack-after-store, retry, DLQ after 3 receives, graceful shutdown. |
| 4:20 | Wrap up | "API is stateless, worker scales on backlog, failures go to a DLQ, Redis gives instant reads." |

---

## 17. Assignment requirements checklist

| Requirement | Where |
| --- | --- |
| 1a. Lightweight API for high-volume uploads | `api/` (Express 5), streaming multipart |
| 1b. Store uploads directly in S3 | `api/src/services/uploader.js` via `multer-s3` |
| 1c. Respond immediately without heavy computation | `202` after S3 write + SQS publish only |
| 2a. Publish file metadata to SQS | `api/src/services/queue.js`, contract in Section 10 |
| 2b. Queue as the decoupling trigger | worker has no HTTP dependency on the API |
| 3a. Worker continuously listens to SQS | `worker/src/worker.js` long-poll loop |
| 3b. Fetch from S3 and transform/analyse | `worker/src/processor.js` + `analyzer.js` |
| 3c. Containerize the worker | `docker/worker.Dockerfile` |
| 3d. Orchestrate with Kubernetes | `k8s/worker.yaml` (+ Redis/API, HPA, KEDA) |
| 4a. Redis cache for recent outputs | `worker/src/result-store.js`, `GET /api/v1/jobs/:id` |
| 4b. Redis-based API rate limiting | `api/src/middleware/rate-limit.js` |

---

## 18. Submission checklist

- [ ] `docker compose up --build -d` works from a clean clone.
- [ ] `make smoke` (or `bash scripts/smoke-test.sh`) shows a completed job.
- [ ] `npm test` passes (19 tests).
- [ ] `.env` is not committed (`git status` should not list it).
- [ ] Repo pushed to GitHub (public or with access for the reviewer).
- [ ] `README.md` included (this file).
- [ ] 2–5 minute demo video recorded (outline in Section 16).
- [ ] Email the repository link to **info@remoteward.com**.

### Optional: run it from a clean copy

```bash
cd /tmp
git clone <your-repo-url> remoteward-check
cd remoteward-check
docker compose up --build -d
bash scripts/smoke-test.sh
docker compose down -v
```

---

## 19. Trade-offs and next steps

- Redis is a single node in the manifests (demo-grade) — production would use
  ElastiCache with replication and a sentinel/cluster-aware client.
- Results are cached, not queried. Analytics across all jobs belongs in a sink
  (S3 Parquet + Athena) rather than scanning Redis.
- The readiness probe calls `HeadBucket` on every check; fine at this cadence, could be
  cached on large fleets.
- Rate limiting is per IP; behind a proxy set `TRUST_PROXY=true` (done in the manifests)
  or key on an API token for tenant-level quotas.
- Very large objects could use ranged GETs / multipart-aware checksums; the current
  analyser is a single streaming pass with O(1) memory.
- Possible extensions: S3 event notifications instead of an explicit publish, a
  `GET /api/v1/jobs/:id/result` raw download, job cancellation, OpenTelemetry tracing,
  and a Grafana dashboard fed by the worker's `/stats`.

---

## 20. Screenshots

These were captured from the Docker Compose stack from Section 4 (LocalStack + Redis +
API + two workers) right after the two uploads in Section 5 — `pipeline-notes.txt` and
`sales-report.csv`. The API answers with JSON, so each screenshot is a browser view of a
real endpoint on the running stack; nothing is mocked or hand-edited.

### 20.1 Health check — `GET /readyz`

```bash
curl -s http://localhost:3000/readyz
```

`{"status":"ready","checks":{"redis":"ok","storage":"ok"}}` means the API can reach
both Redis and the S3 bucket, so it is safe to send uploads to it.

![Readiness check: the API reports Redis and storage as ok](docs/screenshots/01-readiness.png)

### 20.2 Recent jobs — `GET /api/v1/jobs?limit=2`

```bash
curl -s "http://localhost:3000/api/v1/jobs?limit=2"
```

Every upload is visible here the moment it is accepted (`status: queued`) and the same
record is updated once the worker finishes (`status: completed`, plus `processedAt`).
The list is served from Redis and never touches S3 or SQS.

![Recent jobs list showing two completed uploads](docs/screenshots/02-jobs-list.png)

### 20.3 A single job — `GET /api/v1/jobs/<jobId>`

```bash
curl -s "http://localhost:3000/api/v1/jobs/83215386-07b2-4207-8e07-d2647ff3a042"
```

Shows the job id, the state machine (`status`, `attempts`), the S3 pointer behind it
(`bucket`, `key`, `contentType`, `sizeBytes`) and the timeline from upload to processing.

![One job with its S3 pointer and timestamps](docs/screenshots/03-job-detail.png)

### 20.4 The worker's analysis — the `result` block of the same response

The worker streamed the object once to produce the checksum, the byte count, the detected
content kind and the text statistics (this is the `processingMs: 3` job from Section 5.2).

![Analysed result: sha256, content kind, text statistics and top words](docs/screenshots/04-job-result.png)
