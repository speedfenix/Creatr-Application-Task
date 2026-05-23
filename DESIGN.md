# AI Content Production Engine — Design Document

**Role:** Senior AI Engineer Technical Task  
**Scope:** Failure modes, batch controls, prompt versioning, brand drift detection

---

## 1. Failure Modes Under Real Volume

Processing ~200 clips/day across multiple brand identities with three image providers and one motion provider is not a single-point failure problem — it's a cascade problem. Here's where things actually break.

---

### 1.1 First-Frame Regeneration: Provider Response Skew

**The failure:** Nano Banana Pro, Flux Kontext Max, and Seedream v4.5 have different latency profiles and different quality floors. Under volume, the fallback chain creates a silent quality split — some clips get Nano Banana Pro outputs, others get Flux Kontext Max because the primary was rate-limited or timed out, and neither the operator nor the audit trail makes this visually obvious.

At 200 clips/day you'll hit rate ceilings on the primary in bursts, especially if batches are front-loaded in the same timezone window. The fallback kicks in correctly (it's already built), but you end up with a mixed-provider run that *looks* successful and is actually inconsistent brand output.

**Mitigation:**
- Tag every output record with `image_provider_used`, `image_provider_requested`, and `fallback_reason`. This already has an audit trail — make provider provenance a first-class column, not a log line.
- Add a per-run provider-distribution summary to the operator batch view: "142 Nano Banana Pro / 38 Flux Kontext Max / 20 Seedream". That number being non-zero should prompt a review pass, not silent acceptance.
- Set a per-brand-per-run fallback threshold (e.g., >20% fallback = pause run, surface to operator). Some brands have strict visual consistency requirements where mixing providers in one batch is worse than delaying.

---

### 1.2 Motion Provider: Sequential Bottleneck

**The failure:** The image generation step fans out across providers. The motion step (WaveSpeed / Kling v3) does not — it's a sequential dependency. Every clip that makes it through first-frame regeneration queues against the same motion provider pool. Under 200 clips/day this becomes a backlog problem within hours, not a failure per se, but jobs time out waiting, workers stall, and the retry logic starts producing duplicates.

Kling v3 Standard specifically has documented queue depth issues under concurrent job submission. If you're submitting all 200 clips without pacing, you'll get 429s that look like transient errors but are actually sustained throttle. Naive retry with backoff still hammers the same endpoint.

**Mitigation:**
- Enforce a motion-provider concurrency budget per brand identity, not just globally. If you have 5 brands running simultaneously, each gets a slice of the concurrency pool rather than one brand starving the others.
- Implement a polling-based status check for motion jobs (submit → poll) rather than a fire-and-wait pattern. Kling's API is async; if your worker is synchronously waiting on a webhook that never fires, that worker slot is dead.
- Track `motion_job_submitted_at`, `motion_job_polled_at`, `motion_job_completed_at` separately. Wall-clock gap between submit and poll tells you when the queue is saturated before it starts failing.

---

### 1.3 ffmpeg First-Frame Extraction: Silent Corruption

**The failure:** ffmpeg is reliable until the source clip has codec issues — which is common with scraped short-form video. Clips with VFR (variable frame rate), non-standard H.264 profiles, or corrupted moov atoms will produce a technically successful ffmpeg exit code with a visually broken first frame: a black frame, a mid-transition frame, or a macro-blocked frame. This then gets submitted to the image provider as if it were valid.

At scale you can't eyeball these. The image provider will happily regenerate a black frame into a brand-consistent black frame.

**Mitigation:**
- After extraction, run a fast brightness/entropy check on the extracted frame (PIL or cv2, takes ~10ms). A frame with mean pixel value < 15 or entropy < 2.0 is almost certainly a bad extraction — flag it and retry with `ss 0.1` or `ss 0.5` as offset.
- Store extracted frame dimensions and file size alongside the frame. A 0-byte or sub-1KB JPEG from a clip that's 1080p is a signal something went wrong before you spend API credits.
- Log `extraction_strategy` per clip (offset used, codec detected). You'll find patterns: certain Apify source accounts consistently produce VFR clips.

---

### 1.4 Apify Source Intake: Stale Pool Drift

**The failure:** Source accounts get deleted, made private, or start posting content that's off-brand between the time of approval and processing. The pool looks valid, the intake doesn't re-validate at processing time, and you're regenerating clips from a source that no longer represents what was approved.

This is not a rate-limit problem. It's a content governance problem that manifests at volume as wasted compute and brand-inconsistent outputs.

**Mitigation:**
- At batch-start, re-validate source clip availability (HTTP HEAD against the stored CDN URL or Apify stored asset) before submitting to the processing queue. Clips that 404 should be skipped with a `source_unavailable` status, not retried.
- Track source account health as a separate entity: if >30% of clips from a specific source account 404 in a run, flag the account for re-approval rather than processing what's left.

---

### 1.5 Postgres Under Queue Load

**The failure:** The worker queue reads and updates job status rows continuously. At 200 clips/day with multi-step status transitions (pending → extracting → extracted → generating → generated → motion → done), you'll hit lock contention on the jobs table if workers are doing `SELECT FOR UPDATE` without a proper work-claiming strategy.

This looks like slow queue processing, not an error, until jobs start timing out because they couldn't claim a lock fast enough.

**Mitigation:**
- Use `SKIP LOCKED` on the queue polling query. This is non-negotiable for multi-worker queues.
- Add a `claimed_by` + `claimed_at` column with a heartbeat. Workers that die without completing release their claims after a timeout (e.g., 5 minutes no heartbeat = reclaimable).
- Separate the hot queue table from the audit/history table. Write completed job records to an append-only audit table, not back to the same row workers are polling.

---

## 2. Batch Controls

The goal: an operator selects N source clips × M brand identities, kicks off a batch, and doesn't need to intervene unless something genuinely requires a decision.

---

### 2.1 Data Model

```
batch_run
  id                  uuid PK
  name                text
  status              enum(pending, running, paused, completed, failed)
  created_by          text
  started_at          timestamptz
  completed_at        timestamptz
  config              jsonb  -- concurrency, retry policy, provider preferences

batch_job
  id                  uuid PK
  batch_run_id        uuid FK
  source_clip_id      uuid FK
  brand_identity_id   uuid FK
  status              enum(pending, claimed, extracting, generating, motion, done, failed, skipped)
  attempt             int default 1
  claimed_by          text
  claimed_at          timestamptz
  last_heartbeat_at   timestamptz
  error_code          text
  error_detail        jsonb
  provider_used       text
  fallback_reason     text
  output_asset_id     uuid FK nullable
  created_at          timestamptz
  updated_at          timestamptz
```

The cross-product of clips × brands is materialized at batch creation time, not dynamically expanded during the run. This means the batch is fully enumerable before a single job runs — you know the total, you can compute progress, and a resume after interruption just picks up `status = pending OR (status = claimed AND last_heartbeat_at < now() - 5min)`.

---

### 2.2 Retry Policy

Three tiers, not one flat retry count:

| Error Class | Decision | Max Attempts |
|---|---|---|
| Transient (5xx, timeout, rate limit) | Retry with exponential backoff + jitter | 3 |
| Provider fallback exhausted | Skip job, emit `provider_chain_exhausted` event | 1 (no retry, use fallback chain) |
| Content invalid (bad source, extraction failed) | Skip job, flag source clip for review | 1 |
| Unknown / unhandled | Pause *this job*, surface to operator | 1 |

Retries for transient errors use backoff: `min(2^attempt * base_delay + jitter, max_delay)` with base 30s and max 10min. This prevents thundering herd when a provider comes back from an outage.

The distinction between "retry" and "skip" is intentional. An operator reviewing a completed batch should see failed jobs partitioned into: "would succeed if rerun" vs "needs human input" vs "source is bad." A flat `failed` status with retry-everything is noise.

---

### 2.3 Resumability

A batch interrupted mid-run (worker crash, deploy, provider outage) resumes by:

1. Re-setting `status = pending` on all jobs where `status = claimed AND last_heartbeat_at < now() - 5min` (orphaned claims).
2. Leaving `status = done` and `status = skipped` jobs untouched.
3. Restarting workers picks up the pending queue naturally.

No special "resume" operator action needed — the batch_run stays in `running` status, workers reconnect, and processing continues. The operator sees progress increment from wherever it was.

For intentional pauses (operator-triggered): set `batch_run.status = paused`, workers stop claiming new jobs after finishing their current one, in-flight jobs complete normally. Unpause sets status back to `running`.

---

### 2.4 Operator View During a Run

What the operator sees, updated in near-real-time (polling or SSE):

```
Batch: "Campaign Spring 2025 — Launch Week"
Status: Running  |  Started: 14 min ago  |  ETA: ~2h 20min

Progress:  ████████░░░░░░░░░░░░  87 / 400 jobs

Breakdown:
  ✓ Done          82  (94.3%)
  ⟳ In flight      5
  ✗ Failed         0
  ⏭ Skipped        0
  ○ Pending      313

Provider distribution (completed):
  Nano Banana Pro   74  (90.2%)  ← green
  Flux Kontext Max   8   (9.8%)  ← yellow if > threshold
  Seedream v4.5      0

Active brands:
  Acme Corp      41 done / 80 total
  BrandX         41 done / 80 total
  ...

Recent errors: none
```

If the fallback threshold is breached or a job type surfaces for operator review, that row turns red with a single action: "Review & decide" or "Skip all flagged."

The ETA is calculated from a rolling jobs/minute rate over the last 50 completed jobs, not a naive total/elapsed average. Early in a batch the rate is noisy; the rolling window smooths it.

---

## 3. Prompt Versioning, Brand Preservation, Drift Detection

---

### 3.1 Prompt Versioning

Prompts across image providers and the motion provider are different in structure but need unified versioning. The model:

```
prompt_template
  id                uuid PK
  provider          enum(nano_banana_pro, flux_kontext_max, seedream, wavespeed_motion, kling)
  name              text
  version           int
  is_active         boolean
  content           text
  negative_prompt   text nullable
  parameters        jsonb  -- cfg_scale, steps, motion_bucket_id, etc.
  notes             text
  created_by        text
  created_at        timestamptz
  deprecated_at     timestamptz nullable
```

Key decisions:
- **Immutable versions.** Once written, a prompt_template row is never edited — only deprecated and superseded by a new version. This is the only way `batch_job` records can point back to exactly what was used.
- **Per-provider versioning.** A "version 4" for Nano Banana Pro is independent of "version 4" for Kling. They're different providers with different parameter spaces.
- **Rollback = activating a previous version.** Setting `is_active = true` on version N-1 and `false` on version N is the rollback path. Workers always query `WHERE is_active = true AND provider = ?` at claim time, so rollback takes effect on the next unclaimed job without touching in-flight work.
- **Batch-level prompt snapshot.** At batch creation, snapshot the active prompt version IDs into `batch_run.config`. A batch that ran last Tuesday always ran against version 3, regardless of what's active now.

Comparing runs over time: query `batch_job` grouped by `prompt_template_id` joined to drift metrics (section 3.3). You can plot quality scores by prompt version, see which version introduced a regression, and roll back with confidence.

---

### 3.2 Brand Identity Preservation

The core risk: the same person should look like the same person across providers and across days. This is harder than it sounds because:
- Different providers have different aesthetic biases (Flux leans cinematic, Seedream leans illustrative).
- The same provider with the same prompt can drift week-over-week as model weights are updated server-side.
- The "registered brand identity" presumably contains reference images. How tightly the provider anchors to those references varies.

**Structural approach:**

Each brand identity in the registry should have:
- 1-3 canonical reference frames (approved gold standard crops of the person/character)
- A CLIP or DINO embedding of each reference frame, stored at registration time
- A per-provider calibration run: on provider onboarding, generate 10 test outputs and compute similarity to the reference embedding. This becomes the baseline score for that provider × brand pair.

At job completion, compute the embedding of the output first frame and store:
```
batch_job.brand_similarity_score   float  -- cosine similarity to reference embedding
batch_job.brand_similarity_model   text   -- 'clip-vit-l-14' etc.
```

A score below a threshold (calibrated per brand × provider pair) flags the job for review rather than auto-advancing to the motion step. This makes brand preservation a gate, not an afterthought.

For identity-specific preservation (faces), add a secondary check: run a lightweight face-embedding comparison (ArcFace or similar) between the reference frame face and the output frame face. CLIP similarity alone is too coarse for facial identity — a brand-consistent background with the wrong person can score well on CLIP.

---

### 3.3 Drift Detection (Silent Quality Degradation)

The goal is catching drift before operators see it in outputs, not after. Three signal layers:

**Signal 1: Embedding-based drift (weekly)**  
For each active brand × provider pair, compute the mean and standard deviation of `brand_similarity_score` over the trailing 7 days. Flag if the rolling mean drops more than 1.5σ below the 30-day baseline. This catches slow model drift without requiring a human to look at anything.

**Signal 2: Provider-level structural metrics (per-job)**  
Beyond brand similarity, track:
- Sharpness score (Laplacian variance of the output frame) — a sudden drop indicates the provider is generating blurrier outputs, often a sign of a model rollback or infrastructure issue on their end.
- Color histogram distance between source first frame and generated first frame — large shifts suggest the provider is changing the scene more than intended.
- Face detection confidence score — if the source has a detectable face and the output does not, that's a brand preservation failure regardless of CLIP score.

Store all of these as columns on `batch_job`. They're cheap to compute post-generation (~50ms total with PIL + a small model) and build a rich signal history.

**Signal 3: Cross-run A/B comparison (on prompt change)**  
When a prompt version is updated, run the first 10-20 jobs of the new version against a held-out set of clips that were also processed under the previous version. Compute similarity deltas. If the new version scores worse on the held-out set, block the rollout and surface a diff to the engineer who made the change.

This isn't an ML evaluation pipeline — it's 20-50 comparison pairs with a simple threshold. Cheap to run, high signal-to-noise.

**Alerting:**  
Rather than a dashboard the operator has to go check, emit a daily digest:
- "Brand X / Nano Banana Pro: similarity score trending down 8% over 14 days. Last 3 runs below threshold on 12% of jobs."
- "Kling motion provider: sharpness score dropped 15% vs 30-day baseline. Possible model update."

This is the kind of signal that would otherwise only surface after a client complaint.

---

## 4. Three Questions Before Starting

**1. What does "registered brand identity" contain, and who can update it?**  
The whole preservation and drift detection architecture depends on what's in the brand registry. Is it reference images? Text descriptors? IP-adapter embeddings? ControlNet references? If it's just a text prompt describing the person, the identity anchor is weak and the drift detection approach changes significantly. I also need to know whether operators can update brand identity records mid-batch or only between batches — that affects whether I need to snapshot identity data at batch creation time the same way I snapshot prompt versions.

**2. What is the acceptable end-to-end latency per clip, and is there a real-time preview requirement?**  
The design above assumes async processing — operators submit a batch and check back later. If there's a requirement for near-real-time preview of the first-frame regeneration before the motion step is triggered (i.e., operators approve each generated frame before motion runs), the batch architecture changes substantially. Queue depth management, the motion provider concurrency budget, and the operator UX are all different. This also affects whether the motion step can be parallelized or must wait for human sign-off per clip.

**3. What's the error recovery ownership model — who decides to skip vs. retry vs. escalate?**  
In the design above I've drawn lines between automated retry, automated skip, and surface-to-operator categories. But that implies someone has defined what "surface to operator" means in practice: is there an on-call rotation? A Slack alert? An in-app queue? If the engine runs overnight and 40 jobs fail with unknown errors, does the batch pause until morning, or does it continue on remaining jobs and queue the failures for morning review? The answer determines whether "pause on unknown error" or "continue and report" is the right default, which affects how I instrument the worker and what the operator-facing error state looks like.

---

*Document reflects design reasoning for a system processing ~200 clips/day across multiple brand identities. Estimates and thresholds are starting points calibrated to stated scale — all numeric values should be validated against actual provider SLA documentation and observed production metrics before hardening.*
