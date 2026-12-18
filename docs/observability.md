# Ingot — observability

How Ingot's traces, metrics and logs reach on-call, and what a change that adds or alters
something operational should add so that a failure shows. The OTLP environment variables are
described under [Running it](../README.md#running-it) in the README, the metrics Ingot reports
(local blob storage, multipart acceptance, the catalog journal) are listed in its
[Local disk](../README.md#local-disk) tables, and the task queues' `taskrunner.*` metrics in
[the task runner's README](https://github.com/fil-forge/libforge/blob/main/taskrunner/README.md#metrics); this page does not repeat them.

---

## Where signals go

Ingot runs on the appliances, where it pushes traces and metrics over OTLP to Alloy (compose sets
`OTEL_EXPORTER_OTLP_ENDPOINT`) and its container logs ship too; infra-central's alert rules and
`forge-regions` dashboard read `ingot_local_blobs_*`, `ingot_multipart_*` and
`ingot_catalog_journal_*`. Nothing there reads `taskrunner_*`.

## Adding a signal

- **Metrics.** Create instruments through an injectable `MeterProvider` that defaults to the
  global one, as the `ingot.*` instruments do (`s3frontend.Deps.MeterProvider`,
  `Layered.CountBlobReads`) and the runner's do (`taskrunner.Options.MeterProvider`). Prefer a
  signal that answers "is this working?", such as a failure count or a stalled amount, over one
  that only measures volume, and keep attributes low-cardinality: no keys, CIDs or bucket names.
  The exception is a per-bucket storage gauge such as `ingot.catalog.*`. It may carry the
  bucket's space DID as its only label (never the bucket's name), which bounds it at one series
  per bucket, and it reports a snapshot a sweep refreshes rather than querying Postgres at each
  collection. List each new metric in a metrics table in the README, beside the local blob,
  multipart and catalog journal ones.
- **Traces.** Request work runs inside the request's span, and so does a sync task, which runs in
  its caller's context. An async task's handler runs with no span, so a span it starts with
  `tracing.Start` is the root of a trace of its own (`blobs.conclude` in the accept UploadPart queues);
  the local blob sweeper starts one per run (`sweep.local_blobs`), and so does the catalog usage
  sweep (`sweep.catalog_usage`). Postgres queries are traced only under a recording span. A new
  outbound HTTP client uses `tracing.NewHTTPClient()`, or `tracing.NewHTTPClientWithTransport` over
  a transport of its own (`blobhttp.NewClient`, HTTP/1.1 only, for blob PUTs and retrieval GETs).
- **Errors.** A request that ends in an InternalError counts in `ingot.s3.requests` under a
  `reason`. An error from a new network step that can fail requests in bulk should be tagged
  with `cause.Tag` (`internal/cause`) where it leaves that step, with a new `Cause` when no
  existing one fits; otherwise it counts as `other`.
- **Logs.** The daemon logs JSON through zap. Entries at Error level and above are never sampled,
  so a burst of failed requests logs one "S3 request failed" line each, with its request ID;
  entries below Error are sampled as in zap's production config (per second and message, the
  first 100, then every 100th). No entry carries a stack trace.
- **Alerts and dashboard panels** live in fil-forge/infra-central, under `terraform/envs/grafana/`:
  the Forge Regions rule groups (the main Forge Regions group holds the Ingot rules) and the
  `forge-regions` dashboard. Its `docs/observability.md` ("Adding an alert or panel") says how
  to add them. Open a companion PR there, or say in this PR that one is needed.

## Profiling memory and CPU

`ingot serve` serves Go's runtime profiles under `/debug/pprof/` on a listener of its own when
`pprof_addr` (`INGOT_PPROF_ADDR`) is set, for example `127.0.0.1:6060`. Empty, the default,
leaves it off. Profiles contain stack traces and fragments of the gateway's memory, so the host
must be `localhost` or a loopback IP address; the daemon refuses to start with any other host,
with a missing or zero port, with the S3 listener's port, or when the address is in use. In a
container, fetch profiles from inside it, for example with `docker exec`.

Capture a heap profile on the same host while memory is high:

```bash
curl -s http://127.0.0.1:6060/debug/pprof/heap > heap.pb.gz
```

```bash
go tool pprof -top -sample_index=inuse_space heap.pb.gz
```

A second capture a few minutes later, compared with
`go tool pprof -diff_base heap-1.pb.gz heap-2.pb.gz`, shows what keeps growing.
`/debug/pprof/profile?seconds=30` captures 30 seconds of CPU time the same way. Share profiles
only with people you would give access to the node.
