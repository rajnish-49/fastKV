# Storage benchmarks

These benchmarks compare the original single-map store with the current
32-shard store. The saved results are in [singleMap.txt](singleMap.txt) and
[sharded.txt](sharded.txt).

## What is measured

- `Get` and `Set`, one at a time and from many goroutines together
- A mix of 90% reads and 10% writes
- Goroutines that all use one shared key, and goroutines that spread across
  4,096 different keys

Keys are created before the timer starts. Every value is 64 bytes, and writes
replace existing values. Only the store is measured, with no TCP or JSON.

## How to run

From the project root, in PowerShell:

```powershell
go test ./storage -run '^$' -bench '^BenchmarkStore' -benchmem '-benchtime=200ms' -count=5 '-cpu=1,4,16' |
    Tee-Object -FilePath benchmarks/new-run.txt
```

Each case runs five times with `GOMAXPROCS` set to 1, 4, and 16. The parallel
benchmarks use that many worker goroutines; the sequential benchmarks use one.
Don't use `-race` here because it slows everything down and skews the numbers.

## Saved results

For the parallel workload with 4,096 keys and 16 workers, the median of five
runs was:

| Operation | Single map | 32 shards |
| --- | ---: | ---: |
| Get | 50.06 ns/op | 14.03 ns/op |
| Set | 129.4 ns/op | 28.58 ns/op |
| Mixed | 144.3 ns/op | 31.33 ns/op |

These are storage-only results from the recorded machine, not TCP request
times. The results can differ with the workload and hardware. Reproducing the
single-map result requires the original single-map version of the store.

Compare rows that have the same name, including the ending like `-4` or `-16`:

- `ns/op` is the time per operation. Lower is better. For parallel cases, it
  is the total time divided by all the operations that finished.
- `B/op` and `allocs/op` show how much memory each operation allocates.

Use the same machine and the same Go version for both runs. The baseline was run on Go 1.25.6 on Windows. 

## Checking correctness

Benchmarks only measure speed. To check that the store is still correct, run:

```powershell
go test -race ./...
```
