"""
CSS3353 Parallel and Distributed Computing - Assignment, Theme C
Web-server log generator

Creates a large, realistic (but entirely fictional) web-server access log
for the MapReduce log analytics theme.

Usage (from a terminal, in the folder containing this file):

    python generate_logs.py
    python generate_logs.py --lines 5000000 --out access.log

Everyone who uses the same --lines and --seed gets exactly the same file,
on Windows and on Mac. At the end the script prints a SHA-256 checksum;
compare it with the one your lecturer gives you to confirm your file is
correct.

Each line uses the Combined Log Format used by Apache and Nginx:

    IP - - [DD/Mon/YYYY:HH:MM:SS +0800] "METHOD /path HTTP/1.1" STATUS BYTES "REFERRER" "USER-AGENT"

Example:

    10.24.7.193 - - [02/Nov/2026:14:03:22 +0800] "GET /courses/css3353 HTTP/1.1" 200 5123 "-" "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"

All IP addresses come from private or documentation ranges, so no real
person's data is included.

Uses only the Python standard library (Python 3.10 or later).
"""

import argparse
import bisect
import hashlib
import random
import time
from datetime import datetime, timedelta

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
          "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

USER_AGENTS = [
    ("Mozilla/5.0 (Windows NT 10.0; Win64; x64)", 40),
    ("Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5)", 20),
    ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X)", 15),
    ("Mozilla/5.0 (Linux; Android 14; SM-A546E)", 15),
    ("Mozilla/5.0 (compatible; Googlebot/2.1)", 6),
    ("python-requests/2.32", 4),
]

REFERRERS = [
    ("-", 50),
    ("https://www.google.com/", 25),
    ("https://elearning.example.edu.my/", 15),
    ("https://www.facebook.com/", 10),
]


def build_pages():
    """A fictional university website. Returns (path, base_size_bytes)."""
    pages = [("/", 8200), ("/login", 3100), ("/logout", 900),
             ("/search", 6400), ("/news", 9100), ("/events", 7600),
             ("/contact", 2900), ("/about", 4800), ("/admissions", 7300),
             ("/library", 5600), ("/timetable", 11800), ("/results", 6100)]
    for code in ["css3353", "css3953", "css2113", "css2233", "css3013",
                 "css3123", "css1013", "css1123", "mth1013", "eng1013",
                 "css2443", "css3443", "css2553", "css3553", "css4013"]:
        pages.append((f"/courses/{code}", 5200))
        for week in range(1, 15):
            pages.append((f"/courses/{code}/week{week}", 4100))
        pages.append((f"/courses/{code}/assignment", 3600))
    for i in range(1, 41):
        pages.append((f"/news/2026/article-{i}", 12500))
    for i in range(1, 61):
        pages.append((f"/images/campus-{i}.jpg", 184000))
    for name in ["main.css", "app.js", "logo.png", "favicon.ico", "fonts.css"]:
        pages.append((f"/static/{name}", 24000))
    return pages


# Links that no longer exist: always answer 404.
BROKEN_PAGES = ["/old-portal", "/courses/css9999", "/wp-login.php",
                "/admin", "/news/2019/archive", "/.env", "/library/ebooks-old"]


def cumulative(weights):
    total, out = 0.0, []
    for w in weights:
        total += w
        out.append(total)
    return out


def pick(rng, items, cum):
    """Weighted choice using only rng.random(), so results are identical
    on every platform and Python version."""
    r = rng.random() * cum[-1]
    return items[bisect.bisect_right(cum, r)]


def hour_weight(dt):
    """Relative traffic for one hour: busy in daytime, quiet at night,
    lighter at weekends, with an evening peak before deadlines."""
    h = dt.hour
    curve = [0.15, 0.10, 0.07, 0.05, 0.05, 0.08, 0.20, 0.45, 0.80, 1.00,
             1.00, 0.95, 0.85, 0.95, 1.00, 0.95, 0.85, 0.70, 0.60, 0.70,
             0.85, 0.90, 0.65, 0.35]
    w = curve[h]
    if dt.weekday() >= 5:
        w *= 0.55
    return w


def main():
    ap = argparse.ArgumentParser(description="Generate a fictional web-server access log.")
    ap.add_argument("--lines", type=int, default=2_000_000,
                    help="number of log lines (default 2,000,000, about 300 MB)")
    ap.add_argument("--seed", type=int, default=3353,
                    help="random seed (default 3353); keep the default unless told otherwise")
    ap.add_argument("--days", type=int, default=7, help="number of days covered (default 7)")
    ap.add_argument("--out", default="access.log", help="output file name (default access.log)")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    start = datetime(2026, 11, 2, 0, 0, 0)   # Monday 2 November 2026
    n_hours = args.days * 24

    # --- visitors: ordinary users plus a few very busy "heavy hitters" ---
    ips = []
    for _ in range(6000):
        block = rng.random()
        if block < 0.6:
            ip = f"10.{int(rng.random()*256)}.{int(rng.random()*256)}.{1+int(rng.random()*254)}"
        elif block < 0.9:
            ip = f"192.168.{int(rng.random()*256)}.{1+int(rng.random()*254)}"
        else:
            ip = f"172.{16+int(rng.random()*16)}.{int(rng.random()*256)}.{1+int(rng.random()*254)}"
        ips.append(ip)
    ip_weights = [1.0 / (i + 1) ** 0.6 for i in range(len(ips))]   # some users far busier
    heavy = ["203.0.113.7", "203.0.113.42", "198.51.100.23"]           # crawlers / scripts
    ips += heavy
    ip_weights += [sum(ip_weights) * 0.03] * len(heavy)                # ~9% of traffic
    ip_cum = cumulative(ip_weights)

    # --- pages: a few pages are hugely popular (Zipf-like) ---
    pages = build_pages()
    page_order = list(range(len(pages)))
    for i in range(len(page_order) - 1, 0, -1):                        # fixed shuffle
        j = int(rng.random() * (i + 1))
        page_order[i], page_order[j] = page_order[j], page_order[i]
    page_weights = [0.0] * len(pages)
    for rank, idx in enumerate(page_order):
        page_weights[idx] = 1.0 / (rank + 1) ** 1.1
    page_weights[0] = max(page_weights) * 1.5                           # home page is top
    page_cum = cumulative(page_weights)

    ua_list, ua_cum = [u for u, _ in USER_AGENTS], cumulative([w for _, w in USER_AGENTS])
    ref_list, ref_cum = [r for r, _ in REFERRERS], cumulative([w for _, w in REFERRERS])

    # --- how many lines fall in each hour ---
    hour_starts = [start + timedelta(hours=h) for h in range(n_hours)]
    weights = [hour_weight(t) for t in hour_starts]
    total_w = sum(weights)
    counts = [int(args.lines * w / total_w) for w in weights]
    for k in range(args.lines - sum(counts)):                           # fix rounding
        counts[k % n_hours] += 1

    # A server incident: Wednesday 14:00-15:59, many requests fail with 500/503.
    incident = {start + timedelta(days=2, hours=14), start + timedelta(days=2, hours=15)}

    sha = hashlib.sha256()
    t0 = time.perf_counter()
    written = 0
    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        for h, hs in enumerate(hour_starts):
            n = counts[h]
            seconds = sorted(int(rng.random() * 3600) for _ in range(n))
            in_incident = hs in incident
            buf = []
            for s in seconds:
                ts = hs + timedelta(seconds=s)
                ip = pick(rng, ips, ip_cum)

                r = rng.random()
                if r < 0.012:
                    path, base = BROKEN_PAGES[int(rng.random() * len(BROKEN_PAGES))], 0
                    status = 404
                else:
                    path, base = pick(rng, pages, page_cum)
                    status = 200
                    if path in ("/login",) and rng.random() < 0.15:
                        status = 401
                    elif rng.random() < 0.08:
                        status = 304
                    if in_incident and rng.random() < 0.35:
                        status = 500 if rng.random() < 0.7 else 503
                    elif rng.random() < 0.002:
                        status = 500

                method = "POST" if path in ("/login", "/search") and rng.random() < 0.6 else "GET"
                if status == 200:
                    size = int(base * (0.8 + 0.4 * rng.random()))
                elif status == 404:
                    size = 512
                elif status in (500, 503):
                    size = 256
                else:
                    size = 0

                ua = pick(rng, ua_list, ua_cum)
                ref = pick(rng, ref_list, ref_cum)
                line = (f'{ip} - - [{ts.day:02d}/{MONTHS[ts.month-1]}/{ts.year}:'
                        f'{ts.hour:02d}:{ts.minute:02d}:{ts.second:02d} +0800] '
                        f'"{method} {path} HTTP/1.1" {status} {size} "{ref}" "{ua}"\n')
                buf.append(line)
            chunk = "".join(buf)
            f.write(chunk)
            sha.update(chunk.encode("utf-8"))
            written += n
            if (h + 1) % 24 == 0:
                print(f"  day {(h + 1) // 24} of {args.days} done ({written:,} lines)")

    elapsed = time.perf_counter() - t0
    print(f"\nWrote {written:,} lines to {args.out} in {elapsed:.1f} s")
    print(f"SHA-256: {sha.hexdigest()}")


if __name__ == "__main__":
    main()
