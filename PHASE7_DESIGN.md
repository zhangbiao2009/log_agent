# Phase 7: On-Demand RCA API — Design Document

**Layer:** New side path (batch), parallel to the streaming pipeline L1–L6
**Date:** August 20, 2026
**Status:** Draft
**Depends on:** Phase 2 (Drain), Phase 3 (Baselines), Phase 5 (LLM client)

---

## 1. Goal

A developer is paged by PagerDuty. Today they open Grafana, guess a time
range, grep several services' logs by hand, and try to reconstruct what
happened. Phase 7 does that work for them behind an HTTP API.

**Request:** "Give me an RCA for `payment-service` and `auth-service`,
starting 2026-08-20T09:00:00Z."

**Response:** a report containing an event-time timeline, the patterns that
are new or spiking relative to a baseline window, a cross-service onset
ordering, a ranked list of root-cause candidates, an LLM diagnosis with
cited log evidence, suggested next steps, and an audit trail of how the
conclusion was reached.

This is a **pull/batch/request-scoped** workload. The existing agent is a
**push/streaming/process-global** workload. Section 2 explains why that
difference makes this a parallel path rather than a pipeline extension.

---

## 2. Design Constraints

### 2.1 Why the streaming pipeline cannot be reused as-is

| # | Streaming assumption | Why it breaks batch RCA |
|---|---|---|
| 1 | Windows are driven by wall clock — [`aggregator.go:79`](internal/alert/aggregator.go#L79) flushes on `Clock.After(window)` and stamps `Timestamp: Clock.Now()` at flush ([:165](internal/alert/aggregator.go#L165)) | Replaying 30 min of history in 2 s of wall time collapses into **one** window. Onset, peak, and cross-service ordering — the highest-value RCA signals — are destroyed. Batch must bucket on `line.Timestamp`. |
| 2 | [`Filter`](internal/ingest/filter.go#L121) drops every line where `ParseLevel` returns `""` ([:134](internal/ingest/filter.go#L134)) | The deploy line, the config reload, the "reconnecting to pool" INFO line immediately before the error flood — all discarded. Error-only input yields an error histogram, not a root cause. |
| 3 | Baselines are EMAs accumulated over hours of live traffic; [`BaselineStore`](internal/anomaly/store.go#L5) is documented not concurrency-safe | A cold API request has no baseline, so "500 errors" is uninterpretable, and the daemon's baselines cannot be safely shared with concurrent requests. |
| 4 | Every stateful stage is a process-global single owner (Drain tree, aggregator buckets, correlator buffer, lifecycle map); nothing in `Alert`/`Incident` carries a request ID | Two concurrent requests through one pipeline instance interleave into the same aggregation window and correlator buffer, cross-contaminating results. |
| 5 | L6 `LifecycleManager` runs a background ticker with dedup/auto-resolve; `Dispatcher` pushes to Slack/email | An API call must never page anyone, and dedup across unrelated requests is meaningless. |
| 6 | [`LokiSource`](internal/ingest/loki.go#L52) polls forward from `time.Now()`; `limit=5000` with no pagination ([:133](internal/ingest/loki.go#L133)) | Historical range queries silently truncate. A 30-min window over 5 services loses data with no warning. |
| 7 | Correlation needs services present in `dependencies.yaml`; unknown services become singleton incidents ([`correlator.go:88`](internal/correlator/correlator.go#L88)) | Requested services will usually be absent from the YAML, so correlation degrades to none — losing the cross-service view that motivates the feature. |
| 8 | [`BuildPrompt`](internal/diagnosis/prompt.go) describes a 1-minute snapshot, caps at 5 services ([:11](internal/diagnosis/prompt.go#L11)), has no chronology and no token budget | An RCA prompt needs a timeline, baseline deltas, onset ordering, and budget-aware degradation. |

### 2.2 Decision: parallel batch path

Phase 7 adds a **new package `internal/rca/`** that implements batch analysis
directly, reusing the streaming pipeline's *pure algorithms* but none of its
*channel stages*. No existing file is modified except `cmd/agent/main.go`
(to start the server) and the top-level `Config` struct.

**Reused as-is:**

| Component | Reuse |
|---|---|
| [`pattern.Drain`](internal/pattern/drain.go), `pattern.Preprocess` | Pattern templating, unchanged. Same instance drives baseline and incident windows so pattern IDs are comparable. |
| [`ingest.ParseLevel`](internal/ingest/filter.go#L39) | Level detection. Called directly instead of via `Filter`, so nothing is dropped. |
| [`anomaly.PatternBaseline`](internal/anomaly/baseline.go) (`Update`, `IsSpike`, `IsRateJump`, `Stddev`, `ZScore`) | Baseline math. Fed the baseline window's per-bucket counts, which is exactly the sample stream it expects. |
| [`ingest.parseLokiResponse`](internal/ingest/loki.go#L166), `extractService` | Response decoding. The new range source is a **new file in the same package**, so it calls these unexported helpers without editing `loki.go`. |
| `diagnosis.retryableError`, `isRetryable`, `retryDelay` | Retry policy. The new chat client is a new file in `internal/diagnosis`, same trick. |
| [`correlator.DependencyGraph`](internal/correlator/depgraph.go) | Optional service-set expansion and depth as a ranking tiebreaker. |
| [`core.Clock`](internal/core/clock.go) | Time injection convention. |

**Not reused:** `ingest.Filter`, `alert.Aggregator`, `alert.MergeAlerts`,
`anomaly.AnomalyDetector`, `correlator.Correlator`, `incident.LifecycleManager`,
`notify.Dispatcher`, `diagnosis.Diagnoser`, `diagnosis.BuildPrompt`.

**Cost of this choice:** windowing and correlation logic exists twice, in two
shapes. Accepted deliberately — the two shapes are genuinely different
(wall-clock streaming vs event-time batch), and a shared abstraction covering
both would be more complex than either. Section 14 notes the convergence
option if that judgement proves wrong.

### 2.3 Deliberate departure from the channel-stage convention

[CLAUDE.md](CLAUDE.md) mandates `func (s *Stage) Run(ctx, in <-chan In) <-chan Out`
with the double-select pattern. **The batch path does not follow it.** Batch
input is bounded and fully materialized before analysis, and the agent loop
needs *random access* to it (filter by regex, jump to a line's neighbours,
re-slice by pattern). Channels give sequential single-pass access, which is
the wrong data structure. Batch stages are therefore plain functions over
slices and maps.

This is a documented exception scoped to `internal/rca/`, not a change to the
project convention. Streaming stages keep the channel form.

---

## 3. Architecture

```mermaid
flowchart TD
    REQ["POST /v1/rca<br/>services, start, end?"] --> VAL["Validate + resolve<br/>queries, windows, cache key"]
    VAL --> FETCH["1. Range fetch<br/>baseline window + incident window<br/>paginated, per service, concurrent"]
    FETCH --> CORP["2. Build Corpus<br/>ParseLevel + Drain + indexes<br/>request-scoped, no shared state"]
    CORP --> DIG["3. Digest<br/>event-time buckets, baseline deltas,<br/>onset ordering, candidate ranking"]
    DIG --> AGENT["4. Agent loop<br/>digest as initial context,<br/>bounded tool calls over the Corpus"]
    AGENT --> RPT["5. Report<br/>diagnosis + evidence +<br/>investigation trail"]
```

The streaming pipeline is untouched and runs in the same process:

```mermaid
flowchart LR
    subgraph daemon["streaming (L1-L6, unchanged)"]
        S["Source"] --> F["Filter"] --> P["Pattern"] --> AG["Aggregator"] --> AD["Anomaly"] --> C["Correlator"] --> DG["Diagnoser"] --> LM["Lifecycle"] --> D["Dispatcher"]
    end
    subgraph api["batch (Phase 7)"]
        H["HTTP server"] --> J["rca.Job"]
    end
```

Phase budget for a typical request (2 services, 30 min window, 30 min baseline):

| Phase | Typical | Dominated by |
|---|---|---|
| Range fetch | 2–15 s | Loki round-trips (paginated, per service concurrent) |
| Corpus build | 50–400 ms | Drain over N lines |
| Digest | 5–50 ms | pure computation |
| Agent loop | 20–80 s | LLM round-trips (1 + up to `max_tool_calls`) |

---

## 4. Package Layout

```
internal/rca/
  request.go      Request, validation, canonical cache key
  report.go       Report, Finding, TimelineEvent, Candidate, Evidence, Step
  fetch.go        orchestrates RangeSource calls (per-service concurrency, caps)
  corpus.go       Corpus + Line + indexes; BuildCorpus(lines) 
  digest.go       event-time bucketing, baseline comparison, onset, ranking
  context.go      context selection (non-error lines around error clusters)
  agent.go        the bounded tool loop
  tools.go        tool catalog: schemas + Corpus-backed implementations
  prompt.go       system prompt + digest rendering + token budget
  job.go          Job orchestration, phase timing, warnings, partial results

internal/ingest/
  range.go        NEW: RangeSource, LokiRangeSource (paginated), FileRangeSource

internal/diagnosis/
  chat.go         NEW: ChatClient with tool-calling, reuses existing retry policy

internal/api/
  server.go       routes, auth, middleware (request_id, recover, timeout)
  handlers.go     POST /v1/rca, GET /v1/rca/{id}
  jobstore.go     in-memory job registry + TTL + result cache
  sse.go          optional progressive streaming

internal/testutil/
  fake_loki_range.go  NEW: range-aware fake honouring start/end/limit
```

---

## 5. Data Types

### 5.1 Request

```go
// Package rca
type Request struct {
    Services           []string  `json:"services"`
    Start              time.Time `json:"start"`
    End                time.Time `json:"end"`                 // default: now
    Hint               string    `json:"hint,omitempty"`      // free text, e.g. the PD alert body
    BaselineMode       string    `json:"baseline,omitempty"`  // preceding | previous_day | none
    ExpandDependencies bool      `json:"expand_dependencies,omitempty"`
    MaxLinesPerService int       `json:"max_lines_per_service,omitempty"`
    NoCache            bool      `json:"no_cache,omitempty"`
}
```

`Hint` matters more than it looks: pasting the PagerDuty alert text in gives
the agent the symptom to work backwards from, which sharply improves the
first tool call it chooses.

### 5.2 Corpus (request-scoped, immutable after build)

```go
type LineRef string // "payment-service#1423" — stable, citable, resolvable

type Line struct {
    Ref             LineRef
    Service         string
    Timestamp       time.Time
    Level           string // from ingest.ParseLevel; "" allowed and kept
    Raw             string
    PatternID       string
    PatternTemplate string
    InBaseline      bool
}

type Corpus struct {
    Lines     []Line          // sorted by Timestamp asc, then Service
    byService map[string][]int
    byPattern map[string][]int
    byRef     map[LineRef]int
    Patterns  map[string]*PatternInfo
    Incident  TimeRange
    Baseline  TimeRange       // zero when BaselineMode == "none"
    Truncated map[string]bool // per-service: page/line cap hit
}

type PatternInfo struct {
    ID, Template   string
    Services       []string
    IncidentCount  int
    BaselineCount  int
    FirstSeen      time.Time // within the incident window
    LastSeen       time.Time
    Baseline       anomaly.PatternBaseline
    Kind           core.AnomalyKind // reuses AnomalyNone/NewPattern/Spike/RateJump
}
```

The Corpus is built once per request and never mutated afterwards, so every
tool is a pure read. That is what makes the agent loop cheap, deterministic,
and testable.

### 5.3 Report

```go
type Report struct {
    JobID  string `json:"job_id"`
    Status string `json:"status"` // pending|running|succeeded|partial|failed
    Query  Request `json:"query"`

    Incident TimeRange `json:"incident_window"`
    Baseline TimeRange `json:"baseline_window,omitempty"`

    Timeline   []TimelineEvent `json:"timeline"`
    Findings   []Finding       `json:"findings"`
    Candidates []Candidate     `json:"root_cause_candidates"`

    Diagnosis   string   `json:"diagnosis"`
    Severity    string   `json:"severity"`   // P1|P2|P3
    Confidence  string   `json:"confidence"` // high|medium|low
    Suggestions []string `json:"suggestions"`
    Evidence    []Evidence `json:"evidence"` // model-cited lines, resolved from refs

    Investigation []Step   `json:"investigation"` // the tool-call audit trail
    Warnings      []string `json:"warnings"`
    Stats         Stats    `json:"stats"`
}

type Finding struct {
    PatternID, Template string
    Service             string
    Kind                string  // new_pattern|spike|rate_jump|steady
    IncidentCount       int
    BaselineRate        float64 // per bucket, duration-normalized
    ZScore              float64
    FirstSeen           time.Time
    Samples             []LineRef
}

type Candidate struct {
    Service   string
    Score     float64
    Onset     time.Time
    Reasons   []string // "first to error (43s before payment-service)", "2 new patterns", ...
}

type Step struct {
    Tool     string          `json:"tool"`
    Args     json.RawMessage `json:"args"`
    Summary  string          `json:"summary"` // e.g. "12 lines matched"
    Duration time.Duration   `json:"duration"`
}
```

`Investigation` is not decoration — it lets the on-call engineer see which
questions were asked and reproduce them by hand. It is also the primary
debugging surface for prompt regressions.

`Confidence` must be low when the corpus is thin or truncated. A confidently
wrong RCA at 3am is worse than "insufficient evidence, here's what I'd check".

---

## 6. Log Retrieval

### 6.1 Interface

```go
// Package ingest — new file range.go
type RangeSource interface {
    // FetchRange returns all lines for one service in [start, end).
    // truncated reports that a cap was hit before exhausting the range.
    FetchRange(ctx context.Context, service string, start, end time.Time) (lines []LogLine, truncated bool, err error)
}
```

Returning a slice rather than a channel is intentional: the caller needs the
whole window before it can sort by event time (see §2.3).

### 6.2 Pagination (the fix for difficulty #6)

```
cursor := start
for pages := 0; ; pages++ {
    page := queryRange(query, cursor, end, limit)   // direction=forward
    lines = append(lines, page...)

    if len(page) < limit          { break }          // range exhausted
    if len(lines) >= maxLines     { truncated = true; break }
    if pages+1 >= maxPages        { truncated = true; break }

    next := maxTimestamp(page).Add(1 * time.Nanosecond)
    if !next.After(cursor)        { truncated = true; break }  // no-progress guard
    cursor = next
}
```

The no-progress guard matters: if more than `limit` entries share a single
nanosecond the cursor cannot advance, and without the guard the loop spins
forever. Hitting it sets `truncated`, which becomes a `Warning` on the report
and forces `Confidence` down — silent data loss is the failure mode to avoid.

### 6.3 Service → query resolution

Requests name services; Loki needs LogQL. Resolution order:

1. Exact name match in the existing top-level `services:` list → reuse its `query`.
2. `rca.query_template` with the service substituted (e.g. `{app="%s"}`).
3. No template configured → `422` naming the unresolvable services.

Step 1 means services already monitored by the daemon work with zero extra
config. The service name is forced onto every line via the existing
`LokiConfig.Service` override, so downstream keying is correct regardless of
labels.

### 6.4 Concurrency and caps

One goroutine per service per window (incident and baseline fetched
together), bounded by `rca.fetch_concurrency` (default 4). Per-service failure
is **non-fatal**: the service is recorded in `Warnings`, analysis proceeds with
the rest, and the report status becomes `partial`. A page hitting the LLM
with 4 of 5 services beats a 500.

`FileRangeSource` reads the existing NDJSON fixture format and filters by
timestamp, so the whole path is demoable and testable with no network.

---

## 7. Corpus Construction

```
for each fetched line:
    line.Level = ingest.ParseLevel(line.Raw)      // stamp, never drop
    pat := drain.Process(pattern.Preprocess(line.Raw))
    line.PatternID, line.PatternTemplate = pat.ID, pat.Template
sort by (Timestamp, Service)
build byService / byPattern / byRef indexes
```

Two rules that are easy to get wrong:

1. **One Drain instance per request, shared by both windows.** Pattern IDs are
   assigned by insertion order into the Drain tree, so two instances produce
   incomparable IDs and every pattern looks new.
2. **Baseline window processed first.** Drain is stateful and order-dependent;
   feeding the incident window first would let incident-only shapes claim the
   generic templates that baseline lines should have populated.

**Memory bound.** At ~350 B/line, the default 50 000 lines/service × 10
services × 2 windows ≈ 1 M lines ≈ 350 MB worst case. That is too much, so
`rca.max_lines_total` (default 300 000, ≈ 105 MB) caps the aggregate and is
enforced during fetch. With `max_concurrent_jobs: 4` the ceiling is ~420 MB.
Both defaults are tuned down from the per-service cap on purpose.

---

## 8. The Digest

Deterministic pre-analysis. Produced before any LLM call, useful on its own,
and the agent's initial context.

### 8.1 Event-time bucketing

```
bucket(line) = line.Timestamp.Truncate(w)
w = clamp(span/30, 10*time.Second, 5*time.Minute)
```

Auto-sizing to ~30 buckets keeps the timeline legible at any span, from a
5-minute window to a 24-hour one, without the caller choosing a granularity.
`w` is overridable per request.

### 8.2 Baseline comparison

Feed each pattern's **baseline-window per-bucket counts** into
`anomaly.PatternBaseline.Update(count, alpha)` in chronological order. That is
precisely the sample stream the streaming detector supplies, so `IsSpike` and
`IsRateJump` behave identically to L3 — no new statistics to validate.

Classification per pattern, for each incident-window bucket:

| Kind | Condition |
|---|---|
| `new_pattern` | `BaselineCount == 0` |
| `spike` | `IsSpike(count, spike_multiplier, min_samples)` |
| `rate_jump` | `IsRateJump(count, rate_jump_factor, min_samples)` |
| `steady` | otherwise |

When baseline windows and incident windows differ in duration, comparisons use
per-bucket rates, not raw totals. `BaselineMode: none` skips this entirely and
adds a `Warning` — counts are then reported without interpretation, and
`Confidence` is capped at `medium`.

`new_pattern` is the highest-signal finding in log-based RCA and is ranked
first in the digest regardless of volume. A single new FATAL beats 10 000
steady-state timeouts.

### 8.3 Onset ordering

Per service: timestamp of the first WARN+ line, and of the first
`new_pattern`/`spike` occurrence. Rendered as a relative table:

```
auth-service      first error 09:01:12   (t+0)
payment-service   first error 09:01:55   (t+43s)
order-service     first error 09:02:30   (t+78s)
```

This is the cross-service signal that wall-clock windowing destroys (§2.1 #1),
and in practice the single most useful line in the whole report.

### 8.4 Root-cause candidate ranking

```
score = 3.0 * onset_rank_normalized     // earliest onset wins
      + 2.0 * has_new_pattern
      + 1.0 * max_zscore_normalized
      + 1.0 * graph_depth_normalized    // 0 when service absent from dependencies.yaml
```

Weights are heuristic seeds, exposed in `Candidate.Reasons` and offered to the
agent as a **hypothesis to test, explicitly not as a conclusion**. Onset is
weighted above graph depth deliberately: who broke first is stronger evidence
than who sits deeper in a static YAML file that may be stale.

### 8.5 Context selection (the fix for difficulty #2)

For each of the top-N findings, include surrounding lines **at any level**
within ±`context_window` (default 15 s) of the pattern's first occurrence, up
to `context_lines` (default 10) each side. This is where the deploy line, the
config reload, and the "pool exhausted" INFO line earn their place in the
prompt. The agent can also pull more via `get_context`.

### 8.6 Correlation without the dependency graph (the fix for difficulty #7)

The requested service set **is** the correlation group — by naming those
services together the developer has already asserted they are related, which
is better input than `dependencies.yaml`. The graph is used only for:

- `expand_dependencies: true` → add `Calls`/`CalledBy` neighbours of the
  requested services (one hop), surfacing the service the developer forgot.
  Neighbours are marked `expanded: true` in the report.
- `graph_depth` as a ranking tiebreaker (§8.4).

Services absent from the graph are first-class, not degraded.

---

## 9. The Agent Loop

### 9.1 Why agentic

A one-shot call over a digest can summarize symptoms. It cannot do what a
developer does: see DB timeouts in `payment-service`, then grep for
connection-pool messages in the five minutes *before*, then check whether
`auth-service` shows the same signature. That requires follow-up queries whose
content depends on what the previous answer showed.

The digest stays — it is the initial context, and the fallback when the loop
cannot run (§9.5).

### 9.2 Tool catalog

Every tool reads the immutable Corpus. **No tool performs network I/O.** That
single constraint makes the loop cost-bounded, sub-millisecond per call,
deterministic given a corpus, and replayable in tests.

| Tool | Args | Returns |
|---|---|---|
| `search_logs` | `regex`, `service?`, `start?`, `end?`, `level?`, `limit=50` | matching lines with `LineRef`s |
| `get_context` | `ref`, `before=10`, `after=10` | neighbouring lines at any level |
| `list_patterns` | `service?`, `kind?`, `limit=20` | patterns with counts + classification |
| `get_pattern_timeline` | `pattern_id`, `bucket?` | per-bucket counts, incident vs baseline |
| `compare_to_baseline` | `pattern_id` | counts, rates, z-score, classification |
| `list_services` | `window?` | services with error counts and onset times |
| `submit_report` | `severity`, `diagnosis`, `suggestions[]`, `evidence[]`, `confidence` | terminates the loop |

`submit_report` as a tool rather than free text gives schema-validated output
and removes the brittleness of prefix parsing. Invalid `evidence` refs are
dropped with a `Warning` rather than failing the request — the model
occasionally invents a ref, and that should degrade the report, not kill it.

### 9.3 Loop control

```
messages := [system, digest + hint]
for iter := 0; iter < max_iterations; iter++ {
    if budget_exhausted(deadline, tokens, calls) {
        messages += "Budget exhausted. Call submit_report now with your best
                     current assessment and set confidence accordingly."
        force_tool = submit_report
    }
    reply := chat(messages, tools)
    if reply.tool_calls contains submit_report { return parse(...) }
    for each tool_call { messages += dispatch(call) }   // recorded as a Step
}
return digest_only_report(reason: "agent did not converge")
```

Bounds: `max_iterations` 6, `max_tool_calls` 8, wall budget 90 s, token budget
60 k. Temperature 0. Tool results are truncated to `max_tool_result_lines`
(50) with an explicit "N more matches" marker so the model knows to narrow
rather than assume it saw everything.

Every exit path produces a report. There is no path where the caller gets a
bare error after the corpus was successfully built.

### 9.4 Chat client with tool calling

`diagnosis.LLMClient.Complete(ctx, prompt) (string, error)` cannot express
tool calls, so `internal/diagnosis/chat.go` adds a second interface alongside
it (existing files untouched):

```go
type Message struct {
    Role       string     // system|user|assistant|tool
    Content    string
    ToolCalls  []ToolCall // assistant
    ToolCallID string     // tool
}

type ToolSpec struct {
    Name, Description string
    Schema            json.RawMessage // JSON Schema for parameters
}

type ChatClient interface {
    Chat(ctx context.Context, msgs []Message, tools []ToolSpec) (Message, error)
}
```

`HTTPChatClient` targets the OpenAI-compatible `tools`/`tool_calls` fields and
reuses the existing unexported `retryableError`, `isRetryable`, and
`retryDelay` from `llm.go` — same package, new file, zero edits.

### 9.5 Degradation ladder

| Condition | Behaviour |
|---|---|
| Endpoint rejects `tools` (400) | Fall back to a ReAct-style text protocol: the model emits `TOOL: name {json}`, parsed from the reply. One retry. |
| ReAct also fails, or `agent.enabled: false` | One-shot digest prompt via the existing `Complete`, parsed with the existing [`ParseDiagnosis`](internal/diagnosis/parse.go). |
| LLM unavailable entirely | Digest-only report: timeline, findings, candidates, no prose. `Severity` from `diagnosis.HeuristicSeverity`-equivalent logic, `Confidence: low`. |

The deterministic digest is genuinely useful on its own. That is the property
that keeps this feature working during an LLM outage — which, given the
correlation between "our infra is broken" and "everything is broken", is not
a hypothetical.

---

## 10. HTTP API

### 10.1 Endpoints

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/rca` | submit a job; `202` + `job_id`, or `200` with `?wait=true` |
| `GET` | `/v1/rca/{job_id}` | job status + report |
| `GET` | `/v1/rca/{job_id}/stream` | SSE progress (optional) |
| `GET` | `/healthz` | liveness |

Async by default because a 10-service/6-hour query runs for minutes and will
outlive client and proxy timeouts. `?wait=true&timeout=60s` gives a synchronous
`200` for short queries and falls back to `202` on timeout — same job, no work
wasted.

```
POST /v1/rca
{ "services": ["payment-service", "auth-service"],
  "start": "2026-08-20T09:00:00Z",
  "hint": "PD: payment 5xx rate above 10% for 5m" }

202 Accepted
{ "job_id": "a3f9c1", "status": "pending", "poll": "/v1/rca/a3f9c1" }
```

### 10.2 Validation

| Rule | Failure |
|---|---|
| `services` non-empty, ≤ `max_services` (10) | `400` |
| `start` present and before `end` | `400` |
| `end` defaults to now; `end - start` ≤ `max_span` (24 h) | `400` |
| every service resolvable to a query (§6.3) | `422`, naming them |
| `Authorization: Bearer <token>` matches `rca.auth_token` | `401` |
| in-flight jobs < `max_concurrent_jobs`, queue < `max_queue` | `429` + `Retry-After` |

### 10.3 Job store and caching

In-memory registry, `job_ttl` 1 h. Cache key is a SHA-256 over the canonical
request (sorted services, RFC3339Nano bounds, all options), `cache_ttl` 15 min,
`X-Cache: hit|miss`, bypassed by `no_cache: true`. Repeat queries during an
incident are the norm — three engineers asking the same question should cost
one Loki fetch and one LLM budget, not three.

Concurrency: a semaphore of `max_concurrent_jobs` (default 4) worker slots.
Without it, 20 requests means 20 concurrent uncapped LLM calls plus 20 corpora
resident in memory.

### 10.4 Observability

A `request_id` is generated per request, attached to a `*slog.Logger` threaded
through the job, and returned in `X-Request-Id`. Per-phase durations land in
`Report.Stats`. Every job logs one summary line: services, span, lines
fetched, patterns, tool calls, tokens, total duration, status.

### 10.5 Shutdown

The server participates in the existing graceful-shutdown contract: on
SIGINT/SIGTERM stop accepting new jobs, cancel in-flight job contexts, drain
`http.Server` with a timeout, then let the streaming pipeline finish its
drain-then-flush sequence. Job results are in-memory and are lost on restart;
`202` responses therefore document that a job may vanish across a deploy.

---

## 11. Configuration

```yaml
# Existing sections unchanged. New top-level block:
rca:
  enabled: true
  listen: ":8080"
  auth_token: "${RCA_API_TOKEN}"

  query_template: '{app="%s"}'      # fallback when a service isn't in services:
  max_services: 10
  max_span: 24h
  max_lines_per_service: 50000
  max_lines_total: 300000
  fetch_concurrency: 4

  baseline: preceding               # preceding | previous_day | none
  baseline_ratio: 1.0               # baseline duration = ratio x incident duration

  context_window: 15s
  context_lines: 10

  max_concurrent_jobs: 4
  max_queue: 16
  cache_ttl: 15m
  job_ttl: 1h

  agent:
    enabled: true
    max_iterations: 6
    max_tool_calls: 8
    budget: 90s
    max_tokens: 60000
    max_tool_result_lines: 50
```

Thresholds for spike/rate-jump/EMA reuse the existing `anomaly:` block —
detection semantics stay identical between streaming and batch. Endpoint,
model, and timeout reuse `diagnosis:`, and the key still comes from
`LLM_API_KEY`. Each new struct owns a `setDefaults()` applied in its
constructor, per the project convention.

---

## 12. Testing Strategy

| Component | Tests |
|---|---|
| `LokiRangeSource` | pagination across 3 pages; `len(page) < limit` termination; `maxLines` truncation flag; **no-progress guard** (all entries same nanosecond); non-200; context cancellation. Uses new range-aware `testutil.FakeLokiRange` honouring `start`/`end`/`limit`. |
| `Corpus` | ordering; `byRef` resolution; level stamped on non-error lines (regression guard for difficulty #2); baseline-before-incident Drain ordering produces comparable pattern IDs. |
| `digest` | event-time bucketing with a `FakeClock`; auto bucket sizing at 5 m / 1 h / 24 h spans; duration-normalized baseline rates; each of the four classifications; onset ordering; candidate ranking with and without `dependencies.yaml`. |
| `context` | selects non-error neighbours; respects both bounds; handles a finding at the corpus edge. |
| `agent` | scripted `ChatClient` (hand-written, no mock framework): happy path with 3 tool calls; budget exhaustion forces `submit_report`; non-convergence yields the digest report; invalid evidence refs dropped with a warning; unknown tool name; malformed tool args. |
| `tools` | each tool against a fixture corpus, including empty results and `limit` truncation markers. |
| `chat.go` | `tools`/`tool_calls` round-trip against `testdata/mock_llm_server.go` extended with a tool-calling mode; `429` retry; ReAct fallback on `400`. |
| `api` | `httptest` server: each validation rule; `202` then poll to `succeeded`; `?wait=true` timeout → `202`; cache hit; `429` at capacity; `401`. |
| end-to-end | `config/config-rca.yaml` + `FileRangeSource` over a new `testdata/rca-*.ndjson` fixture with a planted cascade (auth → payment → order) and a mock LLM. No network. Asserts the onset ordering and the identified root service. |

Golden files for the rendered digest, so prompt changes show up as a
reviewable diff. `go test -race ./...` must stay clean — the fetch fan-out and
the job store are the new concurrency surfaces.

---

## 13. Failure Modes

| Failure | Behaviour | Report effect |
|---|---|---|
| One service's fetch fails | Continue with the rest | `status: partial`, warning names the service |
| All fetches fail | Fail the job | `status: failed`, `503` |
| Page/line cap hit | Continue with what was fetched | warning, `Confidence` capped `medium` |
| No lines in the incident window | Skip agent, return early | `succeeded`, diagnosis "no log activity in window", suggests widening |
| No baseline data | Skip classification | warning, counts uninterpreted, `Confidence` ≤ `medium` |
| LLM 429/5xx | Existing retry policy, then degrade | see §9.5 ladder |
| Agent exceeds budget | Force `submit_report` | `Confidence: low`, partial `Investigation` |
| Corpus exceeds `max_lines_total` | Truncate oldest-first per service | warning |

The invariant: **once the corpus is built, the caller always gets a report.**

---

## 14. What Phase 7 Does NOT Include

- **Non-log signals** — deploys, metrics, traces, k8s events. `Evidence` is
  shaped to carry them later. This is the largest single limitation: logs
  alone frequently cannot identify a root cause, and "X deployed 2 min before
  onset" is usually the answer when it exists.
- **Report persistence and RAG over past incidents.** In-memory job store
  only. Persisting reports is the prerequisite for "this matches the incident
  from three weeks ago", which is worth more here than on the streaming path —
  Phase 8.
- **PagerDuty webhook ingestion.** `hint` accepts pasted alert text; an actual
  `POST /v1/rca/from-pagerduty` mapping PD service → log services and
  `incident.created_at` → `start` is Phase 8.
- **Shared baselines with the streaming daemon.** Control windows only.
  A persisted `SQLiteStore` (anticipated at [`store.go:3`](internal/anomaly/store.go#L3))
  would let streamed services skip the baseline fetch entirely.
- **Any change to streaming L1–L6 behaviour.**
- **Auth beyond a static bearer token**, multi-tenancy, per-user quotas.
- **Convergence of the two windowing implementations.** If the duplication in
  §2.2 becomes a maintenance problem, the merge point is a shared bucketing
  primitive parameterized by window assigner and flush trigger — deliberately
  deferred until there is evidence it is needed.

---

## 15. Cost & Performance

Per request, 2 services × 30 min incident + 30 min baseline, ~20 k lines:

| Component | Cost |
|---|---|
| Loki queries | ~4–8 range queries (paginated), a few seconds |
| Corpus + digest | ~100 ms CPU, ~10 MB |
| LLM: initial digest prompt | ~4–7 k input tokens |
| LLM: tool round-trips | ~8 × (1 k result + growing history) ≈ 15–25 k tokens |
| LLM: total | ~25–40 k tokens, 20–80 s |

The agent loop costs roughly 5–10× a single Phase 5 diagnosis call. That is
acceptable because it is **human-triggered, not per-alert**: a handful of
requests per incident rather than one per window. The caching in §10.3 and the
`max_tool_calls` bound are what keep it bounded. Contrast with [DESIGN.md](DESIGN.md)
§9, where the whole streaming funnel exists to make L5 rare — here the human
is the funnel.

---

## 16. Open Questions

1. **Does the configured endpoint support OpenAI-style tool calling reliably?**
   The §9.5 ladder covers failure, but if it fails routinely the ReAct fallback
   becomes the primary path and deserves the better prompt engineering.
2. **`previous_day` vs `preceding` as the default baseline.** `preceding` is
   simpler and self-contained; `previous_day` is more robust to slow-building
   degradation and to diurnal traffic. Defaulting to `preceding` with the
   option available; revisit once real queries exist.
3. **Should the agent be allowed to widen the time window?** Currently the
   corpus is fixed at fetch time, which keeps tools network-free. Letting the
   agent re-fetch is strictly more powerful and strictly less bounded.
4. **Multi-hop `expand_dependencies`.** One hop now; N hops risks pulling in
   half the fleet.
