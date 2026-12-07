# SpillJoin roadmap

## Milestones

- [x] Implement a streaming in-memory build and probe CLI with duplicate-key joins, correct CSV behavior, atomic output and deterministic error tests.
- [x] Add disk-backed hash partitions with working-set accounting and scratch quotas. Compare forced-spill output against the in-memory path and seeded reference joins.
- [x] Bound repartitioning and implement chunk-and-rescan for hot keys. Verify skew, scratch exhaustion, I/O failure, cleanup and exact many-to-many results.
- [ ] Publish a reproducible demo, measured benchmarks, architecture and limitations documentation, and a validated v1.0.0 release.

## Release criteria

- Complete every milestone with deterministic offline tests and a green required GitHub Actions check.
- Verify complete output multisets against a seeded oracle, including skew and duplicates, plus scratch cleanup on tested failures.
- Run the dependency-free demo from a fresh checkout and show forced spill and the skew fallback.
- Publish measured wall time, peak RSS, scratch I/O and row counts. Resolve all release-blocking defects.
- Validate the merged tree and publish v1.0.0 through the controller.

## Milestone 2 acceptance coverage

- Seeded full-output multiset comparisons cover the in-memory, forced-spill and automatic-spill paths, both build orientations, duplicate keys, empty keys, Unicode and multiline fields.
- Quota boundary tests count encoded UTF-8 CSV bytes from both inputs and check cleanup after exhaustion.
- Failure cases cover a hot partition exceeding the retained-state budget, malformed input after partition creation, injected scratch-write failure, invalid limits and existing output preservation.
- CLI tests exercise forced spill, scratch directory selection and quota validation. Header-only inputs remain supported.
- The original oversized-partition rejection is superseded by milestone 3's bounded fallback. Operator metrics, measured benchmarks and the standalone demo remain milestone 4 work.

## Milestone 3 acceptance coverage

- Oversized partitions use depth-specific hash passes, bounded to two repartitions, then chunk-and-rescan with a retained-state budget per chunk.
- Hot-key tests verify all 1,600 duplicate pairs in each build orientation and exactly six partition calls, proving that recursion terminates.
- A deterministic collision fixture verifies that a new hash splits an oversized partition without invoking the chunk fallback.
- A seeded small-budget oracle covers multiple oversized keys, empty keys, Unicode and complete output multiplicities.
- Failures cover a single build row larger than the budget, quota exhaustion during repartitioning and an injected fallback probe-read error. Each checks that no output or scratch files survive.
- Existing tests retain malformed-input, scratch-write, atomic publication and encoded quota-boundary coverage.

## Milestone 4 progress

- Success-only JSON metrics expose output rows, build choice, spill, cumulative
  encoded scratch writes, repartitions, fallback partitions, probe scans,
  estimated retained peak and elapsed join time. Regression tests cover both
  build orientations, automatic and forced spill, CSV byte accounting, hot-key
  counters, error behavior and CLI output.
- A dependency-free demo generates deterministic memory, forced-spill and skew
  cases. Fresh workers report peak RSS and join metrics; complete output
  multisets and cleanup are verified after measurement. The offline suite
  executes this entry point.
- Architecture and benchmark protocol document costs, atomicity, memory and
  measurement limits. Measured results are recorded below; publication of the
  release remains gated by controller validation.
- Logical scratch-read accounting covers partial build checks, repartition reads,
  fallback build scans and repeated probe scans. Exact-byte tests cover Unicode,
  quoted multiline fields, both build choices, forced and automatic hot-key spill,
  in-memory zero reads and cleanup without publishing metrics after a read error.
  Counters describe bytes delivered to CSV parsing, excluding buffer read-ahead
  and physical disk traffic.
- A separate streaming benchmark harness generates identical unsorted unique-key
  inputs without retaining them, compares memory, forced and automatic spill in
  fresh workers, and verifies every output pair with a bitset after RSS sampling.
  Raw reports include source/input hashes, byte sizes, budgets, time, RSS and
  scratch counters, plus machine metadata and median/range summaries.
  Offline tests cover the report, automatic path selection, exact verification
  failure cases and invalid workload arguments. They use 4,096 rows; the documented
  representative command uses 100,000 rows and three samples per case.
- Representative benchmark reports for source c2e3c3ee1db50f026a850fd898baca53d5e198e9
  are retained under benchmarks/results. Nine 100,000-row streaming runs and
  15 demo runs passed complete output verification in the offline sandbox.
  BENCHMARKS.md records memory, time and logical scratch traffic with machine
  metadata and measurement limits.
- Final release evidence has been reviewed below. Remaining: the controller must
  pass the release patch through sandbox tests, required hosted CI, exact-head
  merge and merged-tree tests before publishing v1.0.0. The final milestone stays
  open here until those gates complete; the controller registry and release tag
  record the final publication outcome.


## v1.0.0 release review · December 7, 2026

- Functionality: join.py implements named string-key inner joins, duplicate
  multiplicity, streaming probe/output, budget-triggered and forced spill,
  two depth-specific repartitions and bounded chunk-and-rescan fallback.
- Correctness and failures: test_join.py, test_spill.py and test_metrics.py
  cover full seeded output multisets in both build orientations, Unicode and
  multiline CSV, hot keys, exact quota boundaries, oversized rows, malformed
  inputs, injected scratch reads/writes, cleanup and output preservation.
- Architecture: ARCHITECTURE.md documents retained-state estimates, hash
  partitioning, fallback complexity, cumulative scratch quotas and hard-link
  publication. RSS, transient buffers, physical I/O, crash durability and
  unbounded output/time are explicitly outside the guarantees.
- Reproducibility: README.md and BENCHMARKS.md provide standard-library-only
  checkout commands for Python 3.9+ on macOS/Linux. CI runs the offline suite
  on Ubuntu; the controller runs the snapshot in the offline macOS sandbox.
- Demonstration: the retained demo report has five fresh workers for each of
  memory, forced and skew cases at 256 rows per input. Each skew sample verifies
  all 65,536 duplicate pairs and exercises two repartitions and one fallback.
- Measurements: the retained streaming report has three samples per strategy
  at 100,000 rows per input with exact pair verification. Raw time, peak RSS,
  logical scratch bytes, source hashes and environment are published. Source
  SHA-256 values for join.py, benchmark.py and demo.py still match the measured
  revision; both canonical report digests match the environment record.
- Defect review: no release-blocking defect was identified in this review.
  Known operational and measurement limits remain documented, including
  unchanged inputs, hard-link support, cleanup after handled errors rather than
  abrupt termination, warm caches and single-machine performance evidence.
- Version: package metadata and CLI version advance together to 1.0.0. The
  public v1.0.0 tag was absent at review time. Tests, CI, merged-tree validation
  and immutable tag publication are mandatory controller gates, not claimed
  completed by this source patch.
