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

**No power numbers are in the README yet.** These scripts were written and unit-tested in a Linux
container without `powermetrics`; the first real numbers come from running them on the M3.
