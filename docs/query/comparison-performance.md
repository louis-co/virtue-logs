# Comparing log values in LogsQL

The same comparator is used by field extrema, several ordered aggregates and ranked queries. This measurement covers the comparator itself and a warm single-node minimum/maximum reduction. It excludes HTTP, ingestion and startup.

## Why ordinary text allocated

The previous comparator tried signed integers, unsigned integers and more general numeric values before falling back to timestamp, address and natural string comparison. A URL containing `:` or `.` also incurred a failed address parse. A sampled allocation profile of the URL benchmark attributed about 84% of bytes to `strconv` syntax errors including copies of the input, and 16% to failed IPv6 parsing.

The [comparison helpers](../../internal/ql/compare.go) handle plain decimal magnitudes with overflow checks. An explicit sign requires both integers to fit the signed range for exact integer comparison. Two unsigned spellings use the full 64-bit range. Adjacent integer identifiers remain distinct above 2⁵³. Mixed spellings retain the previous fallback to `Number`, including its rounding behavior.

Other checks rule out impossible numeric, timestamp and IP spellings before calling more expensive parsers. The existing unit tables and composite parser handle durations and byte quantities. Natural ordering skips equal 16-byte prefixes only when they end outside a digit run. For example, `node002` and `node2` still tie, while `node10` sorts after them.

Dictionary extrema inspect distinct codes in first-appearance order when the values share a comparison rule. Empty fields remain admissible with any class. A mix can require every row, including repeated codes. For example, the minimum over `0`, `-`, `+1`, `0` changes if the final `0` is skipped. The [dictionary test](../../internal/aggregate/order_class_test.go) checks that case, ties, timestamp offsets, numeric spelling and IPv6 on real stored dictionaries. It compares the reduction and row pipeline on a full range, a clipped range and a noncontiguous selection.

## Measurements

Go 1.26.12 on an Apple M6, macOS arm64, `GOMAXPROCS=2`. Two archives of `34eb69a` shared the same benchmarks. Five successive pairs alternated which build ran first. Times and allocation counts are medians per build. Speed is the median of the five paired baseline/candidate ratios. All numbers compare Open VLogs builds on this machine.

The [comparison benchmark](../../internal/ql/compare_benchmark_test.go) generates 2,048 values per case outside the timer and calculates a running minimum. Time is per comparison. Allocation totals cover all 2,047 comparisons in a pass.

| Input | ns before → after | Paired speed | Allocations before → after |
| --- | ---: | ---: | ---: |
| URL | 181.36 → 20.05 | 9.17× | 14,329 → 0 |
| Host name | 201.79 → 21.27 | 9.36× | 18,423 → 0 |
| Hex trace identifier | 182.93 → 24.93 | 7.34× | 12,282 → 0 |
| UUID | 188.27 → 24.84 | 7.65× | 12,282 → 0 |
| RFC 3339 timestamp | 211.25 → 65.58 | 3.18× | 12,282 → 0 |
| Date | 184.66 → 22.35 | 8.13× | 12,282 → 0 |
| IPv4 | 163.36 → 32.66 | 4.91× | 12,282 → 0 |
| IPv6 | 241.94 → 64.77 | 3.66× | 12,282 → 0 |
| Small integer | 14.53 → 4.92 | 2.95× | 0 → 0 |
| Adjacent nanosecond IDs | 46.44 → 24.47 | 1.88× | 0 → 0 |
| Unsigned 64-bit limit | 96.54 → 27.11 | 3.51× | 4,094 → 0 |
| Signed integer | 16.97 → 6.69 | 2.50× | 0 → 0 |
| Decimal float | 113.36 → 53.86 | 2.04× | 8,188 → 0 |
| Compound duration | 302.60 → 126.62 | 2.46× | 16,376 → 0 |

All pairs are included. The URL speed ranged from 8.79× to 10.32×. Some controls were noisier on this shared host. The fourth baseline IPv6 run took 3,163 ns per comparison while the others took 228–248 ns. The medians limit the impact of that outlier. The zero-allocation results apply to the tested spellings. Unusual numeric syntax and invalid input can still invoke general parsers and allocate.

The [dictionary benchmark](../../internal/aggregate/order_class_benchmark_test.go) reads 2,048 stored rows containing 128 distinct synthetic URLs. Each iteration compiles `stats min(url) lo, max(url) hi`, selects the warm columns, reduces both metrics and validates their exact output. Time fell from **100.43 to 14.79 µs per query** with a 6.79× median paired speedup (6.38–8.03×). Allocations fell from 174,857 to 3,496 bytes and from 3,616 to 46 objects per query. This includes the shared order classification used for dictionary eligibility.

## Correctness and compatibility

[Local checks](../../internal/ql/compare_test.go) compare the new and old algorithms across 64,516 ordered pairs plus running minima and maxima on the benchmark data. The corpus covers NaN and infinities, signed and unsigned limits, exponents, hex floats, quantity units, missing values, Unicode, invalid bytes, leading zeros, address zones, timestamps and mixed types. Fuzzing compares the guarded numeric parser, order classification, natural ordering and overall comparison against their earlier behavior.

The [optional HTTP test](../../internal/ql/compare_oracle_test.go) inserts 256 synthetic rows into a temporary loopback VictoriaLogs v1.56.0 process. It waits for all rows to become visible, checks minimum, maximum and count on 14 fields, calls `/internal/force_flush` and repeats. The test sets `-inmemoryDataFlushInterval=1h` to keep scheduled disk flushes out of the measurement window. The same 12 fields matched exactly on both passes. Two differences already existed in the earlier Open VLogs build. Tests pin both sides explicitly.

| Field | Open VLogs | VictoriaLogs v1.56.0 before and after forced flush |
| --- | --- | --- |
| IPv6 maximum | `2001:db8:8::100` by numeric address order | `2001:db8:8::ff` |
| Decimal minimum | Original spelling `0.000` | `0` |

## Reproduce

Run from the revision introducing the comparison benchmarks. The outputs include the baseline and optimized measurements for each pair.

```sh
set -eu
export GOMAXPROCS=2
out=$(mktemp -d)
echo "$out"
base=34eb69a5ad644f971f014c80efac0cb4c0478229
for arm in ref opt
do
  mkdir "$out/$arm"
  git archive "$base" | tar -xf - -C "$out/$arm"
  cp internal/ql/compare_benchmark_test.go "$out/$arm/internal/ql/"
  cp internal/aggregate/order_class_benchmark_test.go "$out/$arm/internal/aggregate/"
done
cp internal/ql/syntax.go internal/ql/compare.go internal/ql/compare_test.go \
  internal/ql/compare_oracle_test.go "$out/opt/internal/ql/"
cp internal/aggregate/distinct_columns.go internal/aggregate/order_class_test.go \
  "$out/opt/internal/aggregate/"
for arm in ref opt
do
  for pkg in ql aggregate
  do
    (cd "$out/$arm" && go test -c -o "$out/$arm.$pkg.test" "./internal/$pkg")
  done
done
for i in 1 2 3 4 5
do
  set -- ref opt
  if [ $((i % 2)) -eq 0 ]
  then
    set -- opt ref
  fi
  for arm in "$@"
  do
    "$out/$arm.ql.test" -test.run '^$' -test.cpu=2 -test.benchmem \
      -test.bench '^BenchmarkCompareExtrema$' \
      -test.benchtime=70ms >"$out/$arm.$i.txt"
    "$out/$arm.aggregate.test" -test.run '^$' -test.cpu=2 -test.benchmem \
      -test.bench '^BenchmarkDictionaryURLExtrema$' \
      -test.benchtime=100ms >>"$out/$arm.$i.txt"
  done
done
```

To inspect a CPU and allocation profile of the URL control, use either compiled arm. Profiles include fixture generation.

```sh
"$out/ref.ql.test" -test.run '^$' -test.bench '^BenchmarkCompareExtrema$/URL' \
  -test.cpu=2 -test.benchtime=500ms -test.memprofile "$out/url.mem" \
  -test.cpuprofile "$out/url.cpu"
go tool pprof -top -alloc_space "$out/ref.ql.test" "$out/url.mem"
go tool pprof -top "$out/ref.ql.test" "$out/url.cpu"
```

Check the local differential tests and optionally run the release comparison.

```sh
GOMAXPROCS=2 go test -race -count=1 ./internal/ql ./internal/aggregate ./internal/search
GOMAXPROCS=2 go test -run '^$' -fuzz '^FuzzCompareOrder$' -fuzztime=12s ./internal/ql
OPEN_VLOGS_TEST_REFERENCE_BINARY=/path/to/victoria-logs-prod \
  GOMAXPROCS=2 go test -v -count=1 -run '^TestCompareExtremaReference$' ./internal/ql
```
