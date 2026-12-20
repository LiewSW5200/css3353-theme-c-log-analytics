import csv
import os
import statistics
import time
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor

from baseline import analyze_log, result_checksum
from parallel_mr import EXPECTED_CHECKSUM, make_chunks, map_chunk

LOG_FILE = "access.log"
WORKER_COUNTS = (1, 2, 4, 8)
STRATEGIES = [
    ("coarse_8_chunks", 8),
    ("fine_64_chunks", 64),
]
RUNS = 3


def map_chunks_timed(task):
    """Run map_chunks and return this worker's PID and busy time."""
    t0 = time.perf_counter()
    pages, errors, visitors, total_lines, total_errors = map_chunk(task)
    busy_time = time.perf_counter() - t0
    return pages, errors, visitors, total_lines, total_errors, os.getpid(), busy_time


def run_parallel_measured(filepath, workers, num_chunks):
    t_total = time.perf_counter()

    t_split = time.perf_counter()
    chunks = make_chunks(filepath, num_chunks)
    tasks = [(filepath, start, end) for start, end in chunks]
    split_time = time.perf_counter() - t_split

    t_map = time.perf_counter()
    with ProcessPoolExecutor(max_workers=workers) as pool:
        partials = list(pool.map(map_chunks_timed, tasks))
    map_time = time.perf_counter() - t_map

    t_reduce = time.perf_counter()
    pages = Counter()
    errors = Counter()
    visitors = Counter()
    total_lines = 0
    worker_busy = defaultdict(float)

    for p_pages, p_errors, p_visitors, p_lines, _, pid, busy in partials:
        pages.update(p_pages)
        errors.update(p_errors)
        visitors.update(p_visitors)
        total_lines += p_lines
        worker_busy[pid] += busy
    reduce_time = time.perf_counter() - t_reduce

    total_time = time.perf_counter() - t_total

    busy_times = list(worker_busy.values())
    if len(busy_times) < workers:
        busy_times.extend([0.0] * (workers - len(busy_times)))
    avg_busy = sum(busy_times) / len(busy_times)
    imbalance = max(busy_times) / avg_busy if avg_busy > 0 else 1.0

    checksum = result_checksum(pages, errors, visitors)
    match = (checksum == EXPECTED_CHECKSUM) and (total_lines == 2_000_000)

    return {
        "total": total_time,
        "split": split_time,
        "map": map_time,
        "reduce": reduce_time,
        "imbalance": imbalance,
        "match": match,
    }


def amdahl_speedup(f, p):
    return 1.0 / (f + (1.0 - f) / p)


if __name__ == "__main__":
    print(f"Benchmarking {LOG_FILE} ({RUNS} runs per setting...\n")

    baseline_times = []
    for r in range(1, RUNS + 1):
        t0 = time.perf_counter()
        pages, errors, visitors, lines, _ = analyze_log(LOG_FILE)
        dt = time.perf_counter() - t0
        ok = (result_checksum(pages, errors, visitors) == EXPECTED_CHECKSUM) and (lines == 2_000_000)
        baseline_times.append(dt)
        print(f"Baseline (R1) run {r}/{RUNS}: {dt:.3f}s | match={ok}")

    t1 = statistics.mean(baseline_times)
    print(f"--> Mean T1 (R1 baseline) = {t1:.3f}s\n")

    rows = []
    serial_fractions = {}

    for strat_name, num_chunks in STRATEGIES:
        print(f"--- Strategy: {strat_name} ({num_chunks} chunks) ---")
        for w in WORKER_COUNTS:
            runs = [run_parallel_measured(LOG_FILE, w, num_chunks) for _ in range(RUNS)]
            mean_total = statistics.mean(x["total"] for x in runs)
            mean_split = statistics.mean(x["split"] for x in runs)
            mean_map = statistics.mean(x["map"] for x in runs)
            mean_reduce = statistics.mean(x["reduce"] for x in runs)
            mean_imb = statistics.mean(x["imbalance"] for x in runs)
            all_match = all(x["match"] for x in runs)

            speedup = t1 / mean_total
            efficiency = speedup / w

            if w == 1:
                serial_fractions[strat_name] = (mean_split + mean_reduce) / mean_total

            s_amdahl = amdahl_speedup(serial_fractions[strat_name], w)

            rows.append({
                "strategy": strat_name,
                "chunks": num_chunks,
                "workers": w,
                "t1_baseline_s": round(t1, 4),
                "mean_time_s": round(mean_total, 4),
                "split_s": round(mean_map, 4),
                "map_s": round(mean_split, 4),
                "reduce_s": round(mean_reduce, 4),
                "speedup": round(speedup, 3),
                "amdahl_s": round(s_amdahl, 3),
                "efficiency": round(efficiency, 3),
                "imbalance": round(mean_imb, 3),
                "all_match": all_match,
            })

            print(
                f"  p={w} | mean={mean_total:.3f}s  "
                f"(split={mean_split:.4f}s, map={mean_map:.3}s, reduce={mean_reduce:.4f}s) | "
                f"S={speedup:.2f}x | E={efficiency:.2f} | imb={mean_imb:.2f} | match={all_match}"
            )
        print()

    print("=== Amdahl's Law Comparison (using measured f at p=1) ===")
    for strat_name, _ in STRATEGIES:
        f = serial_fractions[strat_name]
        print(f"\nStrategy: {strat_name} | measured serial fraction f = {f:.4f} | ceiling 1/f = {1/f:.1f}x")
        print(f"    {'p':>2} | {'Amdahl S':>9} | {'Measured S':>10} | {'Gap':>7}")
        for row in rows:
            if row["strategy"] == strat_name:
                p = row["workers"]
                print(
                    f"  {p:>2} | {row['amdahl_s']:9.2f} | {row['speedup']:>10.2f} | "
                    f"{row['amdahl_s'] - row['speedup']:>7.2f}"
                )

    csv_file = "benchmark_results.csv"
    with open(csv_file, "w", newline="", encoding="utf-8") as f_out:
        writer = csv.DictWriter(f_out, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    print(f"\nSaved all result to {csv_file}")