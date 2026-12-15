import argparse
import queue
import socket
import threading
import time
from collections import Counter

from baseline import result_checksum
from parallel_mr import EXPECTED_CHECKSUM, make_chunks
from protocol import recv_msg, send_msg


def run_coordinator(host, port, filepath, num_chunks, min_workers):
    chunks = make_chunks(filepath, num_chunks)
    total_tasks = len(chunks)

    task_queue = queue.Queue()
    for task_id, (start, end) in enumerate(chunks):
        task_queue.put((task_id, start, end))

    state_lock = threading.Lock()
    pages = Counter()
    errors = Counter()
    visitors = Counter()
    total_lines = 0
    total_errors = 0
    completed_tasks = set()
    connected_count = 0
    messages_exchanged = 0
    requeued_tasks = 0
    t_work_start = None

    start_event = threading.Event()
    done_event = threading.Event()

    def handle_workers(conn, addr):
        nonlocal total_lines, total_errors, connected_count, messages_exchanged
        nonlocal requeued_tasks, t_work_start

        worker_id = f"{addr[0]}:{addr[1]}"
        current_task = None

        try:
            conn.settimeout(30.0)
            hello = recv_msg(conn)
            if hello.get("type") != "READY":
                print(f"[Coordinator] Unexpected handshake from {addr}: {hello}")
                return

            worker_id = hello.get("worker_id", worker_id)
            with state_lock:
                connected_count += 1
                messages_exchanged += 1
                print(f"[Coordinator] Worker {worker_id} connected ({connected_count}/{min_workers} required)")
                if connected_count >= min_workers and not start_event.is_set():
                    t_work_start = time.perf_counter()
                    start_event.set()
                    print(f"[Coordinator] Starting distributed MapReduce: {total_tasks} tasks\n")

            while not start_event.is_set() and not done_event.is_set():
                start_event.wait(timeout=0.2)

            while not done_event.is_set():
                try:
                    current_task = task_queue.get(timeout=0.2)
                except queue.Empty:
                    continue

                task_id, start, end = current_task
                send_msg(conn, {
                    "type": "TASK",
                    "task_id": task_id,
                    "filepath": filepath,
                    "start": start,
                    "end": end,
                })
                with state_lock:
                    messages_exchanged += 1

                reply = recv_msg(conn)
                if reply.get("type") != "RESULT" or reply.get("task_id") != task_id:
                    raise ValueError(f"Bad reply from {worker_id}: {reply.get('type')}")

                with state_lock:
                    messages_exchanged += 1
                    if task_id not in completed_tasks:
                        completed_tasks.add(task_id)
                        pages.update(reply["pages"])
                        errors.update(reply["errors"])
                        visitors.update(reply["visitors"])
                        total_lines += reply["lines"]
                        total_errors += reply["total_errors"]
                        done_now = len(completed_tasks)
                        print(f"[Coordinator] Task {task_id:02d} done by {worker_id} ({done_now}/{total_tasks})")
                        if done_now == total_tasks:
                            done_event.set()

                current_task = None

            send_msg(conn, {"type": "STOP"})
            with state_lock:
                messages_exchanged += 1
            print(f"[Coordinator] Send STOP to {worker_id}")

        except (ConnectionError,OSError, TimeoutError, ValueError) as exc:
            print(f"[Coordinator] Worker {worker_id} failed ({exc})")
            if current_task is not None and not done_event.is_set():
                with state_lock:
                    requeued_tasks += 1
                print(f"[Coordinator] Re-queueing unfinished task {current_task[0]:02d} for other workers!")
                task_queue.put(current_task)
        finally:
            conn.close()

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen()
    server.settimeout(0.5)

    print(f"[Coordinator] Listening on {host}:{port} (waiting for {min_workers} workers)...")
    threads = []

    try:
        while not done_event.is_set():
            try:
                conn, addr = server.accept()
            except socket.timeout:
                continue
            t = threading.Thread(target=handle_workers, args=(conn, addr))
            t.start()
            threads.append(t)
    finally:
        server.close()

    for t in threads:
        t.join()

    elapsed = time.perf_counter() - t_work_start if t_work_start else 0.0
    checksum = result_checksum(pages, errors, visitors)
    match = checksum == EXPECTED_CHECKSUM

    print("\n=== Distributed MapReduce Summary (R3) ===")
    print(f"Elapsed time:       {elapsed:.2f} s")
    print(f"Tasks completed:    {len(completed_tasks)}/{total_tasks} (re-queued: {requeued_tasks})")
    print(f"Messages exchanged: {messages_exchanged}")
    print(f"Lines processed:    {total_lines:,}")
    print(f"HTTP errors:        {total_errors:,}")
    print(f"Result SHA-256:     {checksum}")
    print(f"Matches baseline:   {match}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Theme C Distributed Coordinator (R3)")
    ap.add_argument("--host", default="127.0.0.1", help="bind address (use 0.0.0.0 for two laptops)")
    ap.add_argument("--port", type=int, default=5000, help="TCP port")
    ap.add_argument("--file", default="access.log", help="path to log file")
    ap.add_argument("--chunks", type=int, default=16, help="number of map tasks")
    ap.add_argument("--min-workers", type=int, default=2, help="workers to wait for before starting")
    args = ap.parse_args()

    run_coordinator(args.host, args.port, args.file, args.chunks, args.min_workers)