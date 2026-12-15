import argparse
import socket

from parallel_mr import map_chunk
from protocol import recv_msg, send_msg


def run_workers(host, port, worker_id, filepath_override, fail_after):
    tasks_done = 0
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.connect((host, port))
        print(f"[{worker_id}] Connected to coordinator at {host}:{port}")
        
        send_msg(sock, {"type": "READY", "worker_id": worker_id})

        while True:
            msg = recv_msg(sock)
            msg_type = msg.get("type")

            if msg_type == "STOP":
                print(f"[{worker_id}] Recieved STOP after {tasks_done} tasks. Exiting cleanly.")
                break

            if msg_type == "TASK":
                task_id = msg["task_id"]
                filepath = filepath_override or msg["filepath"]
                start = msg["start"]
                end = msg["end"]

                if fail_after is not None and tasks_done >= fail_after:
                    print(f"[{worker_id}] SIMULATING CRASH while holding task {task_id:02d}!")
                    return

                pages, errors, visitors, lines, err_total = map_chunk((filepath, start, end))
                send_msg(sock, {
                    "type": "RESULT",
                    "task_id": task_id,
                    "pages": dict(pages),
                    "errors": dict(errors),
                    "visitors": dict(visitors),
                    "lines": lines,
                    "total_errors": err_total,
                })
                tasks_done += 1
                print(f"[{worker_id}] Finished task {task_id:02d} ({lines:,} lines)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Theme C Distributed Workers (R3)")
    ap.add_argument("--host", default="127.0.0.1", help="coordinator IP address")
    ap.add_argument("--port", type=int, default=5000, help="coordinator TCP port")
    ap.add_argument("--id", default="W1", help="worker name (e.g. W1, W2)")
    ap.add_argument("--file", default=None, help="optional local path to access.log")
    ap.add_argument("--fail-after", type=int, default=None, help="simulate a crash after N tasks")
    args = ap.parse_args()

    run_workers(args.host, args.port, args.id, args.file, args.fail_after)