# Power and energy measurements

What is measured: energy per **committed** event (`accepted` in the commit manifests, so dropped,
quarantined or duplicate rows are not counted as work done) over the window from the first
micro-batch start to the last commit.

| Platform | Collector | Domains | Needs |
|---|---|---|---|
| macOS, Apple Silicon | `collect_macos.py` (`powermetrics -f plist`) | `cpu`, `gpu`, `ane`, `soc_combined` | `sudo` |
| Linux x86 | `collect_linux.py` (RAPL powercap) | `package-0`, `core`, `dram`, ... | root, bare metal |

`soc_combined` is SoC power, not wall power: no display, SSD, fans or power-supply loss. Docker
Desktop runs Kafka and MinIO in a Linux VM on the same SoC, so their work is included in SoC power
(that is what we want for "energy per event of the whole local pipeline") but cannot be split out
per process.

Protocol (per configuration, ≥5 repetitions, interleaved):
1. close other apps, plug in power, disable Low Power Mode, note `pmset -g therm`
2. idle baseline 60 s right before each run (`run_power.py --idle-s 60`)
3. cold vs thermally stabilized: run 10 minutes of load first for the "soaked" condition
4. report gross and idle-adjusted µJ/event, events/s/W, p95 lag, and thermal drift together

## Results (M3 Air, 2026-11-28, v2.0 code)

10K events/s offered, 1M events per run, 3 interleaved repetitions per topology, 60 s idle baseline
before each run, `soc_combined`. Full table and caveats: `docs/engineering_evolution.md` §9.
single_read: 777 µJ per committed event (median; range 658–789). three_queries: 932 µJ (919–1203).

The first version of `collect_macos.py` buffered all of `powermetrics`' output and wrote the CSV
when it exited; `run_power.py` stops it when the workload ends, so the first three runs had no
data. It now writes every sample as it arrives.

## How I ran it

```bash
python scripts/streaming.py head --config configs/olx_streaming.yaml \
  --events data/raw/olx/events.parquet --n 1000000 --out data/raw/olx/events_head1000000.parquet
make stream-up && sleep 30
sudo -v; ( while true; do sudo -n true; sleep 50; done ) 2>/dev/null & KEEP=$!
PYBIN=$(which python)
for rep in 1 2 3; do for topo in three_queries single_read; do
  RUN_ID="power-$topo-10k-r$rep-$(date +%H%M%S)"
  sudo -E env "PATH=$PATH" RUN_ID=$RUN_ID RATE=10000 LAG_N=1000000 SKIP_FULL_PRODUCER=1 SKIP_BATCH_PARITY=1 \
    STREAM_SET="streaming.topology=$topo;streaming.lake_prefix=power/$RUN_ID" \
    "$PYBIN" benchmarks/power/run_power.py --idle-s 60 --domain soc_combined -- bash scripts/stream_bench.sh
done; done
kill $KEEP; sudo chown -R "$USER" benchmarks/results results data
python benchmarks/analyze.py benchmarks/results/power
```
