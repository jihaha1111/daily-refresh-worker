# Daily Refresh Worker

Public Drive-only ingestion worker for running expensive refresh jobs on GitHub Actions.

This repository intentionally contains only the worker surface needed to create Drive artifacts for date-based ingestion. It does not contain database loading, dashboard code, private raw data, generated outputs, media cache artifacts, Drive folder URLs, Drive folder IDs, credentials, or project-specific analysis documents.

## Required Repository Configuration

Secrets:

- `RCLONE_CONFIG_GDRIVE`

Variables:

- `RAW_REMOTE_DIR`: rclone path to the raw input directory
- `RUNS_REMOTE_DIR`: rclone path to the per-date run artifact directory
- `MEDIA_CACHE_REMOTE_DIR`: rclone path to the per-date media cache directory

Every workflow installs rclone through `.github/actions/install-rclone`: a pinned
release binary checked against its SHA-256 (a few seconds; apt took 13-182 s per
runner), with apt only as a fallback. Change the version and checksum in that one
file. Do not name its inputs or variables `RCLONE_*`, because rclone reads those as flags.

Do not commit real Drive URLs, folder IDs, tokens, raw files, generated CSVs, or media files.

## Operating Flow

Run these Actions in order for a target `YYMMDD` date:

1. `Prepare Lookup Inputs`
2. `Resolve Link Lookup`
3. `Resolve View Metrics`
4. `Refresh Media Cache`

Amazon marketplace resolution is an independent, optional flow. A private local
repository first creates and uploads
`amazon-marketplace-lookup-input-RUN_KEY.csv`; then run
`Resolve Amazon Marketplace`. The Action writes only private Drive results and a
sanitized aggregate step summary. It accepts exact `amzn.to` and `link.amazon`
inputs, classifies only approved Amazon marketplace destinations, and records an
Associates `tag` separately from marketplace confirmation.

All operational input, shard, result, retry, and media artifacts are read from and written to Drive. Operational workflows must not use GitHub artifact storage.

After the public Actions finish, run the private repository local DB load with `GH_REPO` pointing at this repository:

```bash
GH_REPO=jihaha1111/daily-refresh-worker \
python3 run_threads_to_postgres.py \
  --date YYMMDD \
  --run-id threads-YYMMDD-public-actions \
  --mode local-temp \
  --database-url postgresql:///threads_coupang \
  --write-status \
  --cache-media \
  --media-cache-mode actions \
  --media-cache-max-parallel 6 \
  --media-cache-sleep-seconds 0 \
  --media-cache-performance-grades Gold S A B \
  --media-cache-content-scope non_recipe
```

## View Metrics Defaults

For full operational runs use:

- `max_rows=0`
- `max_parallel=20`
- `target_shard_count=20`
- `shard_size=9999`
- `rate_limit_retries=3`
- `probe_mode=scrapling-dynamic`
- `timeout_seconds=20`
- `fetch_attempts=2`
- `missing_count_attempts=2`
- `missing_count_sleep_seconds=1`
- `sleep_seconds=0`
- `progress_interval=25`
- `log_diagnostics=false`
- `upload_to_drive=true`

`max_rows`, `max_parallel`, `target_shard_count`, `shard_size`, and
`rate_limit_retries` now default to these full-run values, so a dispatch that
omits them no longer silently processes only 10 rows on one VM.

Static mode reuses one keep-alive connection per shard and accepts gzip. On
HTTP 429/403 a shard waits 60s, 120s, 240s (plus jitter) and retries the same
row, doubling the request delay; after 20 clean rows the delay halves back
toward `sleep_seconds`. Only when the retries run out are the remaining rows
marked `unexecuted_after_rate_limit` as before.

The one exception is a shard that is rate limited on its very first row: that
runner's IP was blocked before it sent anything useful, and waiting on the same
IP did not help in practice (2026-12-11: 7 minutes of backoff, 0 rows). Such a
shard stops at once (`--skip-backoff-if-blocked-at-start`). The
`plan_retry` job then lists the shards blocked from the first row, and the
`reprobe` job runs only those shards again on fresh runners (new VMs, usually
new IPs), overwriting their shard CSV. A fresh runner can be blocked from the
first row too (2026-12-11: it waited 7.5 minutes for 0 rows, and a third runner
then finished the shard in 51 s), so the retry rounds also stop at once and
`plan_retry_2`/`reprobe_2` and `plan_retry_3`/`reprobe_3` move a still-blocked
shard to another fresh runner. After round 3 a still-blocked shard keeps its
`rate_limited` rows and `finalize` merges as usual. The rounds reuse the same
steps through the YAML anchors `probe_shard_steps` and `plan_retry_steps`. Each probed row is written to
the shard CSV immediately, and the shard CSV is uploaded even if the probe step
fails. Every rclone retry is jittered and retried up to 7 times: the
`RCLONE_CONFIG_GDRIVE` remote used to rely on rclone's shared public OAuth
client, whose Drive quota is shared by all rclone users, so "Quota exceeded"
appeared even when only one job was calling Drive. Since 2026-12-09 the secret
carries a dedicated Google OAuth client_id/client_secret, and a 10-shard run
saw no quota errors.

The workflow pins `apify-fingerprint-datapoints==0.13.0` and smoke-imports
the selected Scrapling fetcher before installing its browser runtime. This
prevents a known header-generation import failure in the newer transitive
dataset release. After merged results and retry state are uploaded to Drive,
the workflow fails if every input row ended as `request_error` so an unusable
data result cannot appear operationally successful.

## Media Expiry Policy

Media URLs can expire. The media refresh worker preserves non-cached rows as warning metadata instead of failing the run. Expected warning statuses include `expired`, `forbidden`, `download_failed`, and `missing_source_url`.

If non-cached rows are high, rerun only `Refresh Media Cache` later and then rerun the private local DB load for that date.

## Local Checks

```bash
python3 scripts/check_sensitive_strings.py
python3 -m unittest discover -s tests
python3 -m py_compile \
  extract_coupang_body_link_enhanced.py \
  analyze_coupang_performance.py \
  prepare_lookup_inputs.py \
  resolve_af_lookup_inputs.py \
  resolve_amazon_marketplace_lookup.py \
  resolve_view_lookup_inputs.py \
  run_media_refresh_download.py \
  prepare_media_refresh_queue.py \
  sync_media_cache_drive.py \
  normalize_media_cache_extensions.py \
  src/threads_coupang_pipeline/*.py
```
