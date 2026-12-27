# Stream selector performance

A LogsQL selector such as `{app=api,zone!=west}` tests the stored stream identity. An event field named `app` can have a different value. Both the row matcher and the vector scan therefore read `_stream` alone. The benchmark below isolates that comparison. It excludes disk reads, column decompression, network latency, storage indexes and result formatting.

## Execution

* For up to eight distinct simple label names, the compiler sorts those names and assigns a slot to each. The matcher scans the sorted identity once, matching a known label name and its delimiters as one literal when possible. Slots begin empty so a missing label and an empty value have the same comparison semantics. A negative test still requires a valid identity.
* The scanner checks every label, including any suffix after the last requested name. Ordinary printable ASCII values borrow the original string for the duration of one match. Escapes and non-ASCII values use the same Go string decoder as the full parser. Quoted names, unusual spacing, out-of-order labels, larger selectors and unrecognized syntax go through `logdata.ParseStream`. That parser decides whether to accept the input and rejects duplicate labels.
* The original AND groups, OR alternatives, exact comparisons, regular expressions and membership tests operate on the extracted values. No selector can infer a pruning hint from an ordinary field with the same name.
* A compiled selector can memoize both matches and misses across scan workers. It compares the complete identity on every hit, probes at most four slots and stores a private copy of each admitted identity. Each slot is published once. A full table or collision only affects reuse. The cached label strings and decisions expire with the compiled selector.

The memo table has 128 slots. Identities longer than 512 bytes bypass it. Each selector's allowance is the filter memory limit divided by the parser's 8,192-term ceiling. Below 2,048 bytes of allowance the cache stays disabled. At a 64 MiB limit, the allowance is 8,192 bytes, including 1,024 bytes for the pointer table and a charge of 32 bytes plus twice the string length per entry. This bounds admitted entries conservatively. The fixed compiled predicate, allocator overhead and temporary full-parser work are separate costs.

## Measurements

The [benchmark](../../internal/predicate/stream_benchmark_test.go) supplies 4,096 prebuilt strings per pass to the same `Accept` callback used by a column scan. Each pass verifies the match count against expectations computed from fixture parameters. A storage dictionary may call this callback once per distinct code, so these are costs per tested identity. They cannot be multiplied directly by log volume to predict HTTP latency.

The Web fixture cycles through all 384 combinations of six ad engines and 64 counters. Its second query combines membership, positive regex, equality and inequality with an OR. The reused Jetstream control cycles through 15 combinations of collection and operation. Its distinct variants add a unique repository label to each stream. The last two fixtures use unique pod names to check missing labels with negative regex and quoted values with escapes.

Go 1.26.12 on an Apple M6, macOS arm64, with `GOMAXPROCS=2`. A separate two-worker storage fuzz test ran on the same host during the comparison. Five sequential pairs alternated which binary ran first. Times and allocations are medians for each build. Speedups are the median of the five paired baseline/candidate ratios. These are local microbenchmarks of two Open VLogs builds.

The first pass includes a new selector compilation and an initially empty memo table on every iteration. The repeated pass reuses the same compiled predicate across iterations. The fresh case still allows repeated labels within one 4,096-value scan.

| Fixture | First pass ns/stream before → after | Paired speed | Repeated ns/stream before → after | Paired speed | First pass bytes per 4,096 before → after |
| --- | ---: | ---: | ---: | ---: | ---: |
| Web inequality | 130.50 → 29.65 | 4.40× | 120.70 → 25.71 | 4.73× | 964,442 → 6,584 |
| Web OR | 157.50 → 54.42 | 2.88× | 145.40 → 49.04 | 2.94× | 967,653 → 9,737 |
| Jetstream reused, regex | 17.45 → 13.62 | 1.28× | 14.60 → 11.71 | 1.24× | 22,082 → 17,169 |
| Jetstream distinct, exact | 362.60 → 63.28 | 5.72× | 343.00 → 61.52 | 5.59× | 1,405,022 → 6,376 |
| Jetstream distinct, regex | 380.40 → 74.47 | 5.08× | 361.20 → 72.01 | 5.03× | 1,418,305 → 19,522 |
| Missing and negative regex | 244.80 → 67.84 | 3.63× | 230.00 → 63.34 | 3.64× | 1,401,581 → 13,993 |
| Escaped values | 216.10 → 72.00 | 3.00× | 204.80 → 70.10 | 2.92× | 1,407,634 → 20,398 |

For distinct Jetstream identities with exact tests, the five first-pass speedups ranged from 5.56× to 6.09×. The low-cardinality control already benefited from caching in the older build and improved by 1.28–1.32×. Escapes still require decoding and produced 4,011 allocations per repeated pass. Performance on quoted names and other full-parser cases can differ.

## Reproduce

From the revision introducing this benchmark, build both arms from the same clean archive with the same Go toolchain. Only the selector implementation changes. Run one binary at a time and compare the `ns/stream` and `B/op` columns by matching case name and pair number.

```sh
set -eu
export GOMAXPROCS=2
out=$(mktemp -d)
echo "$out"
base=9c9144d8452c0664d97c19935c90203d29e38ff4
for arm in base new
do
  mkdir "$out/$arm"
  git archive "$base" | tar -xf - -C "$out/$arm"
  cp internal/predicate/stream_benchmark_test.go "$out/$arm/internal/predicate/"
done
cp internal/predicate/stream.go internal/predicate/stream_match.go \
  internal/predicate/stream_match_test.go "$out/new/internal/predicate/"
for arm in base new
do
  (cd "$out/$arm" && go test -c -o "$out/$arm.test" ./internal/predicate)
done
for i in 1 2 3 4 5
do
  set -- base new
  if [ $((i % 2)) -eq 0 ]
  then
    set -- new base
  fi
  for arm in "$@"
  do
    "$out/$arm.test" -test.run '^$' -test.cpu=2 -test.benchmem \
      -test.bench '^BenchmarkStream(Selectors|FirstPass)$' \
      -test.benchtime=100ms >"$out/$arm.$i.txt"
  done
done
```

## Correctness controls

[Regression tests](../../internal/predicate/stream_match_test.go) compare individual row and vector results with independent expectations, including spoofed ordinary fields. Other checks exercise malformed suffixes, duplicate or reordered labels, escapes, Unicode, selectors beyond eight slots, cache limits, concurrent readers and an artificial full-hash collision. The fuzz target compares the scanner with the general parser, including arbitrary strings encoded as canonical values.

The optional loopback test compares seven selectors against VictoriaLogs v1.56.0 over 512 synthetic rows. It checks sorted event IDs, including missing labels, OR groups, membership, anchored regex and escapes. Malformed data is tested only locally.

```sh
GOMAXPROCS=2 go test -race -count=1 ./internal/predicate ./internal/search
GOMAXPROCS=2 go test -run '^$' -fuzz '^FuzzStreamValueScan$' -fuzztime=10s ./internal/predicate
OPEN_VLOGS_TEST_REFERENCE_BINARY=/path/to/victoria-logs-prod \
  GOMAXPROCS=2 go test -count=1 -run '^TestStreamSelectorReference$' ./internal/predicate
```
