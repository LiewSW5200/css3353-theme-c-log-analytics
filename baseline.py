import hashlib
import json
import time
from collections import Counter

def analyze_log(filepath):
    page_counts = Counter()
    errors_per_hour = Counter()
    visitor_counts = Counter()
    total_lines = 0
    total_errors = 0

    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            parts = line.split()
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

def result_checksum(page_counts, errors_per_hours, visitor_counts):
    payload = {
        "pages": sorted(page_counts.items()),
        "errors": sorted(errors_per_hours.items()),
        "visitors": sorted(visitor_counts.items()),   
    }
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()

if __name__ == "__main__":
    t0 = time.perf_counter()
    pages, errors, visitors, total_lines, total_errors = analyze_log("access.log")
    elapsed = time.perf_counter() - t0

    print(f"Processed {total_lines:,} lines in {elapsed:.2f} s")
    print(f"Total HTTP errors (4xx/5xx): {total_errors:,}")

    print("\n--- Top 5 Pages ---")
    for path, count in pages.most_common(5):
        print(f"  {path:30} {count:,}")

    print("\n--- Top 5 Error Hours ---")
    for hour, count in errors.most_common(5):
        print(f"  {hour:20} {count:,}")

    print("\n--- Top 5 Visitors (IPs) ---")
    for ip, count in visitors.most_common(5):
        print(f"  {ip:20} {count:,}")

    checksum = result_checksum(pages, errors, visitors)
    print(f"\nResult SHA-256: {checksum}")