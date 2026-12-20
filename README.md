# CSS3353 Parallel & Distributed Computing - Theme C: MapReduce Log Analytics

**Group:** 1
**Members:** David Ling Zhe Yi BCS25090033, Dennis Sia Neng Yi BCS25090027, Liew Shou Wee BCS25090037
**Repository:** https://github.com/LiewSW5200/css3353-theme-c-log-analytics.git

## Overview
This project analyses a 2,000,000-line (~300 MB) synthetic web-server access log (`access.log`) to compute:
1. **Requests per page**
2. **HTTP errors (4xx/5xx) per hour**
3. **Top visitors (IP addresses)**

It progresses from a **sequential baseline (R1)** to a **shared-memory parallel MapReduce version (R2)** and a **distributed TCP coordinator-worker version with crash recovery (R3)**, verifying exact output equivalence via SHA-256 checksums **(R4)** and evaluating performance across 1, 2, 4, and 8 workers **(R5)**.

## Requirements
- **Python 3.10 or later** (tested on Python 3.12.0, standard library only - no third-party packages required)

## Project Files
| File | Purpose |
| :--- | :--- |
| `generate_logs.py` | Lecturer-provided script to regenerate `access.log` deterministically |
| `baseline.py` | **R1:** Sequential single-process baseline + SHA-256 result checksum |
| `parallel_mr.py` | **R2:** Multi-process parallel MapReduce using newline-aligned byte-offset chunks and local `Counter` combiners |
| `protocol.py` | **R3:** Framed TCP messaging protocol (4-byte big-endian lenght header + UTF-8 JSON) |
| `coordinator.py` | **R3:** Distributed coordinator with dym=namic task queue, clean `STOP` termination, and worker crash re-queueing |
| `worker.py` | **R3:** Distributed worker process (supports `--fail-after` for fault-tolerance testing) |
| `benchmark.py` | **R5:** Automated 3-run benchmark sweep (1, 2, 4, 8 workers; 8 vs. 64 chunks) with Amdahl's Law and load imbalance |
| `benchmark_results.csv` | Recorded R5 benchmark data used to generate report tables and charts |

## Step 1: Generate the Dataset (`access.log`)
`access.log` (~300 MB) is excluded from Git and the submission zip via `.gitignore`. Regenerate it locally using default settings:

```bash
py generate_logs.py