# ReplaySafe Agent — Research Project PRD

**Suggested GitHub repository:** `kafka-replay-safe-agent`  
**Research title:** Failure Recovery and Idempotent Tool Execution in Kafka-Driven LLM Agents  
**Duration:** Two weeks  
**Status:** Proposed plan

## 1. Purpose

Build a reproducible local research system that measures duplicate external actions and repeated LLM computation when an asynchronous AI agent retries after failures.

The agent consumes support requests from Kafka, classifies each request, retrieves a relevant policy, and creates a simulated ticket through FastAPI. MongoDB stores tickets and durable agent progress.

The project supports practical Kafka learning and produces a research report demonstrating experimental reasoning. It is an empirical systems study, not a claim of a new model architecture or a general solution to distributed transactions.

## 2. Problem

A consumer may create a ticket and crash before committing its Kafka offset. After restarting, it receives the same record and may repeat the action. Producers may also publish multiple records representing the same logical request.

The root cause is a failure boundary between Kafka progress, agent state, and external side effects—not simply an LLM lacking memory. AI adds repeated inference cost and potentially inconsistent decisions across retries.

Checking a database before inserting is insufficient under concurrency. The ticket service must enforce uniqueness atomically.

## 3. Research questions and hypotheses

- **RQ1:** How do recovery strategies affect duplicate tickets, missing work, and correct completion under controlled failures?
- **RQ2:** Does persisting agent decisions reduce repeated LLM calls and token usage?
- **RQ3:** What latency overhead do checkpoints and idempotent tools introduce?
- **Exploratory:** How often do repeated inference attempts change classification, policy selection, or ticket arguments?

Hypotheses:

1. Basic retries produce duplicate tickets in the post-action, pre-commit crash window.
2. Completed-event deduplication leaves a failure window before completion is recorded.
3. Tool-side idempotency prevents duplicate persisted tickets within the action-key scope.
4. Saved decisions reduce repeated inference after a checkpoint, but cannot eliminate repetition before that checkpoint is durable.

## 4. Scope

### In scope

- One local Kafka broker, initially one partition and one consumer.
- One shared Avro schema file for the Kafka request value, loaded by the producer and the agent from a local folder.
- Python producer and consumer with manual offset commits.
- Constrained agent workflow: classify, retrieve policy, prepare arguments, call ticket tool.
- FastAPI mock ticket service and local MongoDB.
- Deterministic mock inference and a limited real-LLM evaluation.
- Langfuse Cloud traces for that real-LLM subset, written by the agent and keyed by `event_id`.
- Scripted crashes, lost-response simulation, reproducible experiments, plots, and report.

### Out of scope

- AWS, production high availability, broker failover, Kubernetes, and frontend development.
- A running Confluent Schema Registry, schema-id wire format, and schema-evolution experiments.
- A self-hosted Langfuse stack. The real-model subset uses Langfuse Cloud.
- Jira or Confluence integration.
- Semantic duplicate detection across different request IDs.
- Training a transformer or implementing unrestricted autonomous planning.
- Global exactly-once guarantees across Kafka, databases, LLM providers, and arbitrary APIs.

Every request in the core benchmark requires exactly one ticket. A single local broker supports consumer-recovery experiments, not cluster-resilience claims.

## 5. Architecture and stack

```text
Python producer → Kafka → Python agent → FastAPI ticket service
                              ↓                    ↓
                        MongoDB ledger       MongoDB tickets
                              ↕
                     Policy retrieval + LLM
                              ↓
                        Langfuse Cloud
                     (real-model runs only)

Experiment controller → failure injection, restart, evaluation
```

The agent and ticket API run as separate processes. They use separate MongoDB collections and do not share a transaction. The agent accesses tickets through HTTP, never by directly modifying the ticket collection.

| Component | Choice |
|---|---|
| Broker | Official Apache Kafka Docker image, KRaft mode |
| Kafka client | Python `confluent-kafka`, bytes in and bytes out |
| Kafka value encoding | Avro binary from `schemas/support-request-value.avsc`, via a local library such as `fastavro` |
| Ticket service | FastAPI |
| Persistence | MongoDB with persistent Docker volume |
| Retrieval | Fixed policy corpus with BM25 baseline |
| Inference | Mock adapter plus configurable real-model adapter |
| Real-model traces | Langfuse Cloud, write-only, keyed by `event_id` |
| Infrastructure | Docker Compose |
| Evaluation | Python, JSONL/CSV exports, standard plotting tools |

Pin dependency and container versions during implementation. No GPU or separate vector database is required for the initial scope.

## 6. Identity and guarantee boundaries

The producer creates a stable `event_id` once per logical request and preserves it across retries. Include it in the message body and set the Kafka key to that same UTF-8 `event_id`.

### Key, partition, and consumer group

The benchmark topic has one partition and one consumer. Every record is appended to that partition. The offset is the consumer group's position on it. One in-flight record keeps a later commit from skipping earlier unfinished work. Extra partitions and extra consumers are deferred.

With one partition, the key does not change routing. It also does not deduplicate. Two records with different offsets may share one `event_id`, which is the duplicate-publication case. The agent takes identity from `event_id` in the decoded Avro value. Commit and skip decisions use the ledger and the ticket API, then the Kafka offset. Kafka record headers are unused: no schema id and no idempotency field on the record. The `Idempotency-Key` header is HTTP, on `POST /tickets`.

The consumer uses a stable `group.id` and `enable.auto.commit=false`. Kafka stores the committed offset for that group, topic, and partition. The agent does not persist the offset. A restart joins the same group and resumes at the last committed position. A crash before commit leaves that position unchanged, so the same record is delivered again. A different group has its own position and would miss that replay. `auto.offset.reset=earliest` applies only when the group has no committed offset yet. Isolate groups and topics between strategy runs, or reset offsets explicitly before the run.

### Recovery on redelivery

Redelivery after a missing commit is the situation under test. The agent does not store the previous offset in order to skip it. Kafka already holds the group's position. An agent-side copy used as a skip list would drop work whose ticket or ledger write never finished.

On each delivery, including a replay:

1. Decode the Avro value and derive `action_key = event_id + ':create-ticket'`. The model must not generate or modify this key, and the key must not be derived from model-generated ticket text.
2. If the strategy keeps a ledger, load progress for that `event_id`. Status `completed` ends the workflow without another ticket. A saved decision is reused when the strategy has one.
3. Call the ticket API. Protected mode sends the action key as `Idempotency-Key`. The same key and the same payload return the original ticket. A conflicting payload returns HTTP 409.
4. Persist completion when the strategy records it.
5. Commit this record's offset only after those steps.

Strategy A has no ledger and no idempotent API, so the redelivery can insert a second ticket. Strategies B and C consult the ledger. Strategies C and D rely on the ticket API. The Kafka offset stays the group's committed position.

Protected mode enforces at most one ticket per action key. Eventual completion is a separate property measured after recovery. Identical content with different request IDs represents distinct work in this study.

Repeated keys with conflicting payloads return HTTP 409 rather than silently overwriting the original ticket. Keep keys and completed records for the entire experiment; expiry is outside scope.

## 7. Data models

### Kafka request

The logical request is:

```json
{
  "schema_version": 1,
  "event_id": "request-0042",
  "customer_id": "customer-12",
  "message": "I was charged twice. Please help.",
  "created_at": "2026-11-20T00:00:00Z"
}
```

The Kafka value is that record encoded as Avro binary. The key remains the UTF-8 `event_id`. Ground-truth labels live in evaluator fixtures and are not provided to the agent.

The shared schema file is `schemas/support-request-value.avsc`:

```json
{
  "type": "record",
  "name": "SupportRequest",
  "namespace": "replay_safe",
  "fields": [
    {"name": "schema_version", "type": "int"},
    {"name": "event_id", "type": "string"},
    {"name": "customer_id", "type": "string"},
    {"name": "message", "type": "string"},
    {"name": "created_at", "type": "string"}
  ]
}
```

This folder is the mock schema registry. The producer and the agent look up the subject name `support-request-value` and load that file. Lookup is a local file read inside the existing Python processes. There is no registry process and no schema id stored in the Kafka record. The topic configuration names the subject, and both processes encode and decode with that same file.

`confluent-kafka` only transports the resulting bytes. Encode and decode with a local Avro library. The ticket API, the agent ledger, and experiment exports stay JSON or BSON. Request hashes and ticket payload hashes use the decoded fields in a canonical form, so the Avro byte layout does not change identity checks.

### Agent ledger

- Unique `event_id` within each isolated experiment run.
- Request hash to detect conflicting ID reuse.
- Status: `received`, `decision_saved`, `completed`, or `failed`.
- Saved classification, priority, policy ID, and validated ticket arguments.
- Action key, ticket ID, timestamps, and error information.
- Prompt/model identifiers and inference usage metadata.

Persist the decision and tool arguments together in a single document update. A `received` record does not mean work is complete. Start with sequential processing; concurrent ledger ownership is outside the initial scope.

### Ticket

- Ticket ID, event ID, action key, canonical payload hash.
- Customer ID, category, priority, policy ID, and summary.
- Creation timestamp.

Protected mode uses a unique index on `action_key`. Baselines use separate collections without that index, so database protection cannot accidentally hide their failures.

## 8. FastAPI contract

| Endpoint | Purpose |
|---|---|
| `POST /tickets` | Create a ticket or return an existing one |
| `GET /tickets/{ticket_id}` | Inspect a ticket |
| `GET /health` | Readiness check |

Protected requests include an `Idempotency-Key` header. Ticket creation uses an atomic single-document MongoDB upsert with `$setOnInsert`, backed by the unique index. Ticket fields, action key, and payload hash belong in the same document.

Handle concurrent duplicate-key errors by fetching the existing ticket and comparing its payload hash. Do not reserve the key in one write and create the ticket in a later write.

- New ticket: HTTP 201.
- Identical retry: HTTP 200 and original ticket ID.
- Conflicting payload: HTTP 409.

The service must support a test mode that persists a ticket and then drops or withholds the response. A caller timeout must not be interpreted as proof that creation failed.

## 9. Agent behavior

1. Poll the Kafka record, decode its Avro value with the shared schema, and validate the fields.
2. Derive stable request and action identities.
3. Consult durable progress if the strategy supports it.
4. Classify, retrieve policy, and prepare ticket arguments unless a decision is reusable.
5. Validate structured output and allowed policy IDs.
6. Persist the decision if enabled.
7. Call the ticket API.
8. Persist completion if enabled.
9. Commit the consumed record's offset synchronously.

Set `enable.auto.commit=false` and preserve the consumer group across restarts. Kafka stores that group's offset; the agent does not. Establish starting offsets explicitly per run. `auto.offset.reset=earliest` is not a reset mechanism for groups with valid committed offsets. Recovery on redelivery is specified in section 6.

Use one in-flight message initially so commits cannot skip unfinished earlier work. Apply bounded retries to transient failures. Expose validation failures and exhausted retries as failed outcomes rather than counting them as successful completion.

Output validation is an agent guardrail. Duplicate prevention is enforced by stable identity, durable progress, and the ticket API's atomic behavior.

## 10. Experimental strategies

| Strategy | Completion deduplication | Saved decisions | Idempotent API |
|---|---:|---:|---:|
| A: basic retry | No | No | No |
| B: completed-event deduplication | Yes | No | No |
| C: durable ledger + idempotent tool | Yes | Yes | Yes |
| D: idempotent tool only | No | No | Yes |

A/B/C are required. D is the preferred ablation: C versus D isolates the value of persisted decisions beyond ticket uniqueness. Repeated inference in D may produce conflicting payloads; record those conflicts.

Use identical requests, model settings, prompts, policies, retry settings, and paired fault schedules. Instrumentation must not become hidden recovery state for baselines. Langfuse traces follow the same rule: the agent writes them and does not read them to choose its next step.

## 11. Fault scenarios

| Scenario | Injection | What it tests |
|---|---|---|
| Normal | No fault | Quality and overhead |
| Duplicate publication | Same event ID in two records | Logical-request deduplication |
| Pre-checkpoint crash | After inference, before decision save | Inference persistence gap |
| Post-checkpoint crash | After decision save, before API call | Reasoning reuse |
| Post-ticket crash | Ticket created, completion not saved | Duplicate-action window |
| Response loss | Ticket persisted, HTTP response unavailable | Uncertain external outcome |
| Pre-commit crash | Completion saved, Kafka offset not committed | Completed-work reuse |

Inject abrupt process termination at explicit checkpoints. Where a strategy lacks a checkpoint, use the corresponding logical stage. The external controller tracks fired faults so restarts do not create an endless crash loop.

Kafka, MongoDB, and the ticket service remain alive during consumer-crash tests. Their data persists. Restart the same consumer group after a fixed delay. Isolate topics/groups and collections between strategy runs or verify a clean reset.

## 12. Dataset and inference

- Generate 200 labelled support requests across billing, account access, and technical support.
- Provide approximately 10–15 short policy documents with explicit IDs.
- Include varied wording, manually checked labels, and separate development/evaluation subsets.
- Preserve IDs for intentionally repeated submissions.
- Freeze prompts before final evaluation and keep labels out of retrieval context.

Run the full matrix with deterministic mock inference first. Then run a smaller fixed held-out subset with a real LLM. The mock stage validates recovery behavior, not real-model quality.

Record exact model identifiers and settings. Do not substitute cached model responses in a way that conceals repeated inference. Low temperature does not guarantee deterministic decisions.

### Real-model traces

Langfuse Cloud records the limited real-LLM runs. Each generation includes the `event_id`, so a replay shows up as another call on the same request. The trace stores the prompt, model name, settings, output, token counts, and latency.

The agent writes these traces and does not read them. A Langfuse record is not agent progress, not a response cache, and not a reason to skip inference or the ticket call. The mock matrix keeps its call counts on the local inference counter and does not call Langfuse.

Ticket counts still come from MongoDB. Langfuse does not see the Kafka offset, the ledger, or the ticket document. A crash can end the process before the in-flight Langfuse event is sent, so that attempt remains in the unknown-usage count. Project keys stay in the local environment and out of Git.

## 13. Metrics and analysis

Let `t_i` be persisted tickets for logical request `i`, and `N` be unique valid requests.

| Metric | Definition |
|---|---|
| Excess tickets per request | `sum(max(t_i - 1, 0)) / N` |
| Requests with duplicates | `count(t_i > 1) / N` |
| Missing-ticket rate | `count(t_i == 0) / N` at the fixed evaluation deadline |
| Correct completion | Exactly one ticket with correct category and policy |
| LLM calls per request | Attempted inference calls divided by `N` |
| Token usage | Reported input/output tokens, with unknown usage identified |
| Recovery time | Failure injection to durable completion, including fixed restart delay |
| End-to-end latency | Publication to completion; median and p95 |
| Decision drift | Disagreement across repeated decisions for one request |
| Payload conflicts | HTTP 409 responses and affected requests |

Count tickets from MongoDB, not agent logs or Langfuse. Track attempted and completed inference separately because an interrupted call can have uncertain usage. Use the local counter for the mock matrix. Use Langfuse token and latency fields for the real-model subset, and keep attempts with no delivered trace in the unknown-usage count.

Run at least five paired seeded repetitions of the mock matrix. Show run-level distributions and confidence intervals where feasible; retries from one request are not independent samples. Report incomplete requests explicitly rather than silently excluding them from latency results.

Required plots: duplicate/missing outcomes by strategy and scenario, LLM calls per request, and recovery/latency distributions. Generate result tables from scripts.

## 14. Acceptance criteria

- Local infrastructure starts through documented commands and persists data.
- A published request decodes with `schemas/support-request-value.avsc`, and the Kafka key equals `event_id`.
- Duplicate publication produces two Kafka offsets with the same logical ID.
- A single published record is replayed after the scripted pre-commit crash.
- Strategy A reproduces duplicate tickets in the targeted failure window.
- Strategy B demonstrates its completion-recording gap.
- Strategy C creates no duplicate tickets in the tested matrix and reports any incomplete work transparently.
- Strategy C reuses saved decisions after checkpoints; pre-checkpoint repetition remains measurable.
- Different IDs create different tickets, even for identical message text.
- Protected API uniqueness, concurrent calls, and conflicting payloads are verified.
- Raw results include configurations, seeds, dependency versions, and model settings.
- Real-model runs have Langfuse traces keyed by `event_id`, and those traces are not an input to recovery.
- Report contains actual findings, limitations, negative results, reproduction commands, and an AI-use acknowledgement.

These are outcomes to verify, not assumptions about results.

## 15. Two-week plan

| Days | Deliverable |
|---|---|
| 1–2 | Local Kafka/MongoDB, shared Avro schema, producer/consumer round trip, manual commits, replay demo |
| 3–4 | FastAPI modes, unique index, atomic creation and payload-conflict checks |
| 5–6 | Dataset, policies, constrained agent, mock inference, strategies A/B |
| 7–8 | Ledger, strategy C, crash and lost-response recovery |
| 9–10 | Experiment runner, mock matrix, strategy D if feasible |
| 11–12 | Limited real-model runs with Langfuse traces, analysis, plots, failure inspection |
| 13–14 | Research report with AI acknowledgement, README, reproducibility check, short demo |

If time is limited, preserve A/B/C, duplicate publication, post-ticket crash, and a small real-model subset. Defer extra retrieval features and multiple consumers first.

## 16. Repository layout

```text
kafka-replay-safe-agent/
├── README.md
├── prd.md
├── compose.yaml
├── .env.example
├── pyproject.toml
├── schemas/
│   └── support-request-value.avsc
├── src/
│   ├── producer/
│   ├── agent/
│   ├── ticket_api/
│   └── common/
├── data/
│   ├── policies/
│   └── requests/
├── experiments/
│   ├── configs/
│   ├── runner.py
│   └── evaluate.py
├── tests/
├── results/
│   └── README.md
└── report/
    ├── report.md
    └── figures/
```

Exclude credentials, database volumes, and unnecessary large outputs from Git. Include representative raw artifacts and commands for reproducing the full study. Use synthetic customer data only.

## 17. Research report

Target 5–8 pages plus references and appendix:

1. Abstract and research questions.
2. Background: Kafka replay, idempotency, agent checkpointing.
3. Architecture and guarantee boundaries.
4. Dataset, baselines, fault model, and protocol.
5. Results and ablation analysis.
6. Failure cases, AI decision drift, and cost tradeoffs.
7. Threats to validity and follow-up work.
8. AI acknowledgement, following the rules below.

Check the application or venue instructions before drafting the statement. Some universities require declaring any AI use in application materials, including research proposals and writing samples.

### Spelling and grammar

Disclosing a basic spelling or grammar check is optional under most journal policies. For a PhD application, include one short sentence anyway. It costs nothing, shows integrity, and removes doubt if an AI-text detector flags the writing.

> Generative AI (ChatGPT) was used only for spelling and grammar correction. All ideas, analysis, and text are the author's own.

Name the tool actually used. Keep this sentence only when AI was limited to spelling and grammar. Ideas, analysis, and prose stay the author's.

### Figures

| Figure type | Requirement |
|---|---|
| Results and data plots (charts, tables, metrics) | Produce them from project code and data (matplotlib, or ggplot2 if R is used). An AI-generated results figure is a research-integrity failure. |
| Architecture or method diagrams (agent pipeline, system design) | Draw them in draw.io, Excalidraw, TikZ, or Mermaid. AI may help write Mermaid or TikZ source; the author designs the content. |
| Decorative or illustrative images | Omit them. They look unprofessional in academic writing. |

If an AI image is used despite the rule above, label the caption `Generated with …` and mention that image in the AI statement.

Result plots live in `report/figures/` and are regenerated from `experiments/` scripts. The architecture diagram in the report is authored, and its source (Mermaid, TikZ, or the drawing file) stays in the repository.

### AI-assisted implementation

Using AI to write code is part of the research process, so declare it. In the AI-agents field, the disclosure is a strength when it shows judgement:

- Separate authorship from assistance: the author designed the agent architecture, experiments, and evaluation; implementation was AI-assisted.
- State how the generated code was checked: tests, manual review, and reproducible results.
- Publish the code on GitHub with a README and pinned dependencies (`pyproject.toml`, or `requirements.txt` / `renv.lock` if those are what the project uses). Reviewers need to see that it runs.
- The author must be able to explain every part. Interviewers will ask why a piece was implemented a given way and what happens under a change. Being unable to explain the code is the risk; the AI use is the disclosure.
- Treat AI-assisted coding as part of the method. Where it helped and where it failed is itself a valid observation in this study.

> Code was developed with AI assistance (Claude Code / GitHub Copilot). The author designed the system architecture, experiments, and evaluation; all generated code was reviewed, tested, and validated by the author. Source code is available at [GitHub URL].

Replace the tool names and URL with the ones used. Suggested repository: `kafka-replay-safe-agent`.

## 18. Budget and limitations

- No AWS charges for the proposed local setup. Check available RAM and Docker disk usage before implementation.
- Use mock inference for the large matrix. Set a proposed US$10–20 real-model spending cap and size runs from measured token usage; this is not a price quote.
- Use Langfuse Cloud only for the real-model subset. The mock matrix does not call it, and the project keys stay on the local machine.
- A single-node MongoDB setup supports the required single-document atomic operation. Cross-document transactions are intentionally unnecessary.
- A ledger cannot alone resolve uncertain external side effects; protected mode depends on ticket-service idempotency.
- Crashes before an inference checkpoint can still repeat reasoning and charges.
- Local results do not establish production-scale throughput or availability.
- Synthetic data and a small model sample limit generalisation.
- This plan requires a focused literature review before claiming research novelty.

## 19. Starting references

- [Kafka quickstart](https://kafka.apache.org/44/getting-started/quickstart/)
- [Kafka design and delivery semantics](https://kafka.apache.org/44/design/design/)
- [MongoDB atomicity](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/)
- [MongoDB unique indexes](https://www.mongodb.com/docs/manual/core/index-unique/)
- [Apache Avro specification](https://avro.apache.org/docs/1.12.0/specification/)
- [Langfuse observability overview](https://langfuse.com/docs)

Verify version-specific documentation during implementation and expand the bibliography with agent-recovery research.
