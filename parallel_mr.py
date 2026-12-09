import argparse
import os
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

from baseline import result_checksum

EXPECTED_CHECKSUM = "7d756c6b273ed911b20c0ebdbe2dcee34f2c46e2aecc59560fe28fd7715e80e7"


def make_chunks(filepath, num_chunks):
    """Split a large log file into byte ranges (start, end) aligned to full lines."""
    file_size = os.path.getsize(filepath)
    if num_chunks <= 1:
        return [(0, file_size)]

    step = file_size // num_chunks
    boundaries = [0]

    with open(filepath, "rb") as f:
        for i in range(1, num_chunks):
            pos = i * step
            if pos <= boundaries[-1]:
                continue
            f.seek(pos)
            f.readline()
            new_pos = f.tell()
            if boundaries[-1] < new_pos < file_size:
                boundaries.append(new_pos)

    boundaries.append(file_size)
    return [(boundaries[i], boundaries[i + 1]) for i in range(len(boundaries) - 1)]


def map_chunk(task):
    """Map + Combiner: each worker parses its byte range into private Counters."""
    filepath, start, end = task
    page_counts = Counter()
    errors_per_hour = Counter()
    visitor_counts = Counter()
    total_lines = 0
    total_errors = 0

    with open(filepath, "rb") as f:
        f.seek(start)
        pos = start
        while pos < end:
            raw_line = f.readline()
            if not raw_line:
                break
            pos += len(raw_line)

            parts = raw_line.decode("utf-8").split()
            if len(parts) < 9:
                continue

            total_lines += 1
            ip = parts[0]
            hour = parts[3][1:15]
            path = parts[6]
            status = int(parts[8])

            page_counts[path] += 1
            visitor_counts[ip] += 1

            if status >= 400:
                errors_per_hour[hour] += 1
                total_errors += 1

    return page_counts, errors_per_hour, visitor_counts, total_lines, total_errors


def run_parallel(filepath, workers, num_chunks):
    t_total = time.perf_counter()

    t_split = time.perf_counter()
    chunks = make_chunks(filepath, num_chunks)
    tasks = [(filepath, start, end) for start, end in chunks]
    split_time = time.perf_counter() - t_split

    t_map = time.perf_counter()
    with ProcessPoolExecutor(max_workers=workers) as pool:
        partials = list(pool.map(map_chunk, tasks))
    map_time = time.perf_counter() - t_map

    t_reduce = time.perf_counter()
    pages = Counter()
    errors = Counter()
    visitors = Counter()
    total_lines = 0
    total_errors = 0

    for p_pages, p_errors, p_visitors, p_lines, p_err_total in partials:
        pages.update(p_pages)
        errors.update(p_errors)
        visitors.update(p_visitors)
        total_lines += p_lines
        total_errors += p_err_total
    reduce_time = time.perf_counter() - t_reduce

    total_time = time.perf_counter() - t_total
    return {
        "pages": pages,
        "errors": errors,
        "visitors": visitors,
        "total_lines": total_lines,
        "total_errors": total_errors,
        "split_time": split_time,
        "map_time": map_time,
        "reduce_time": reduce_time,
        "total_time": total_time,
    }

if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Theme C Parallel MapReduce (R2)")
    ap.add_argument("--file", default="access.log", help="path to log file")
    ap.add_argument("--chunks", type=int, default=32, help="number of file chunks")
    args = ap.parse_args()

    print(f"Running parallel MapReduce on {args.file} with {args.chunks} chunks...\n")
    t1_time = None

    for w in (1, 2, 4, 8):
        res = run_parallel(args.file, workers=w, num_chunks=args.chunks)
        checksum = result_checksum(res["pages"], res["errors"], res["visitors"])
        match = checksum == EXPECTED_CHECKSUM

        if w == 1:
            t1_time = res["total_time"]
        speedup = t1_time / res["total_time"]
        efficiency = (speedup / w) * 100

        print(
            f"workers={w} | total={res['total_time']:.2f}s "
            f"split={res['split_time']:.3f}s, map={res['map_time']:.2f}s, reduce={res['reduce_time']:.3f}s | "
            f"speedup={speedup:.2f}x | eff={efficiency:.1f}% | "
            f"lines={res['total_lines']:,} | match={match}"
        )