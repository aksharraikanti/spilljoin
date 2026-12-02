# Demo and benchmark protocol

From a fresh checkout with Python 3.9+ on macOS or Linux, no installation or
third-party dependencies are needed:

```sh
python3 -B -m unittest discover -s tests -v
python3 -B -m spilljoin.demo
python3 -B -m spilljoin.demo --rows 256 --repeats 5 > demo-results.json
```

The demo generates deterministic CSVs in private temporary directories. Every
measurement runs in a fresh Python worker, joins the inputs, samples peak RSS,
then compares the complete output multiset and header to a reference join.
Temporary inputs and output are removed. A mismatch or missing skew fallback
exits unsuccessfully. The offline suite exercises the same entry point.

The memory and forced cases use identical unique-key inputs and an 8 MiB build
budget; each emits N pairs. The skew case uses a single hot key, a 1,500-byte
build budget, bounded repartitioning and chunk-and-rescan; it emits N squared
pairs. All cases use N rows per input. Rows are bounded to 8..1000 and repeats
to 1..10 so this correctness demonstration has a predictable maximum workload.

## Reading the report

The JSON includes Python and platform metadata, case, repeat, rows, budget,
elapsed join seconds, peak RSS bytes and operator counters. RSS is the worker's
process lifetime high-water mark sampled immediately after the join, before
oracle construction and output verification. It includes interpreter startup,
imports and fixture generation, and is not incremental join memory. macOS
reports bytes; Linux reports KiB, which the harness converts to bytes.

Join timing excludes fixture generation, worker startup and verification.
It includes parsing, output, partitioning and atomic publication. RSS and time
vary with Python, allocator, OS, filesystem and cache state. Keep raw samples;
compare median and range across fresh workers. Forced and memory runs are
comparable for the same N. Skew runs do more output work and should not be
interpreted as an equivalent throughput comparison.

scratch_written_bytes is cumulative encoded scratch output. scratch_read_bytes
counts UTF-8 bytes in text lines delivered to the scratch CSV parser, including
partial build checks, repartition reads and repeated fallback probe scans.
It preserves CSV quoting, multibyte characters and line endings, but excludes
buffer read-ahead, original inputs and joined output. Counting re-encodes each
consumed line, so elapsed time includes this instrumentation cost. Neither field
measures physical disk I/O or filesystem cache traffic. probe_passes is a scan
counter, including empty scans; use scratch_read_bytes to quantify logical reads.

## Larger streaming workloads

The separate benchmark harness writes fixtures one row at a time and validates
every output pair after sampling RSS. It retains one bit per expected key during
verification, rather than materializing a reference join. Each input has N unique
keys in a different rotated order. Values include Unicode, commas and newlines.
The memory, forced and automatic cases use identical inputs and emit N rows.

```sh
python3 -B -m spilljoin.benchmark --rows 100000 --repeats 3 \
  --memory-limit-mib 128 --spill-limit-mib 1 \
  --revision FULL_40_CHARACTER_COMMIT_SHA \
  --environment-note 'Record CPU model, physical RAM, filesystem and storage here' \
  > streaming-results.json
```

Replace the revision and environment note with the actual source and machine
details. Revision is caller-supplied metadata, not independently verified by the
harness. The report also hashes join.py and benchmark.py to identify the code
measured even when a commit is unavailable. TMPDIR can select a benchmark volume;
record its filesystem and storage type in the note.

The default workload is 100,000 rows per input, three fresh workers per case.
The memory and forced cases both use a 128 MiB retained-state budget; automatic
spill uses 1 MiB. Larger values are supported up to one million rows and ten
repeats. Budgets must satisfy 1 <= spill < memory <= 4096 MiB. The harness fails
if a memory run spills or an automatic run does not spill: adjust budgets for
the selected size rather than mislabeling measurements. Peak RSS is sampled
before the verifier's bitset and output reading. Fixture generation and streamed
input hashing precede the join and are outside join timing; their process memory
is included in lifetime peak RSS.

Keep the complete JSON: it contains each sample's time, RSS, input byte sizes
and SHA-256 digests, output byte size, build budget, output count and all operator
metrics, including logical scratch reads and writes. It also reports Python,
OS, architecture, processor description (when supplied by the platform), logical
CPU count, source hashes, optional commit, and the environment note. Median,
minimum and maximum time and RSS are summaries; the raw samples remain intact.

These are warm-cache measurements of freshly written inputs. The harness does
not drop OS caches or claim cold-storage throughput. Cases run in a fixed order,
so repeat on an otherwise idle machine and report cache and order limitations.
The unique-key workload isolates streaming and spill costs; use the separate
hot-key demo for bounded fallback and quadratic output behavior. Small offline
tests exercise the harness at 4,096 rows, reject incorrect outputs and invalid
budgets, and check report semantics without timing thresholds. Those tests do
not constitute the default 100,000-row measurement or release evidence.

## Release evidence still required

No measured performance numbers are published in this change. The automated
demo tests verify correctness and report shape; they do not establish performance.

Before release, collect and retain raw results on a documented machine and
filesystem, record the source commit, CPU, RAM, Python version, command, budgets,
input sizes, output counts and cache conditions, and explain the measurements.
Retain both logical scratch byte counters with the raw measurements and their
semantics above. Include larger streaming workloads beyond this small
demo and show the effect of the build budget on RSS, scratch traffic and time.
Publish results and limitations without a machine-independent speed claim.
