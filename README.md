# AI Content Production Engine — Design Document

Design document for the Senior AI Engineer technical task.

## Contents

- [`DESIGN.md`](./DESIGN.md) — Full design document covering:
  1. Failure modes under real volume
  2. Batch controls (state model, retry policy, resumability, operator UX)
  3. Prompt versioning, brand preservation, and silent drift detection
  4. Three questions before starting

## Scope

The system processes ~200 short-form vertical video clips per day across multiple brand identities, using a three-provider image generation fallback chain (Nano Banana Pro → Flux Kontext Max → Seedream v4.5) and a motion video step (WaveSpeed / Kling v3 Standard).

Stack: Next.js, Postgres + Drizzle ORM, Cloudflare R2, Apify, ffmpeg, worker queue.
