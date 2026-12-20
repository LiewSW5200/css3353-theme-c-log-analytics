import json
import struct

HEADER_FMT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FMT)


def send_msg(sock, payload: dict) -> None:
    """Serialize a dict as UTF-8 JSON and send it with a 4-byte length prefix."""
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    header = struct.pack(HEADER_FMT, len(body))
    sock.sendall(header + body)


def _recv_exact(sock, num_bytes: int) -> bytes:
    """Read exactly num_bytes from a TCP stream, or raise ConnectionError if closed."""
    chunks = []
    remaining = num_bytes
    while remaining > 0:
        piece = sock.recv(remaining)
        if not piece:
            raise ConnectionError("Peer closed the connection")
        chunks.append(piece)
        remaining -= len(piece)
    return b"".join(chunks)


def recv_msg(sock) -> dict:
    """Receive one length-prefixed JSON message and return it as a Python dict."""
    header = _recv_exact(sock, HEADER_SIZE)
    (length,) = struct.unpack(HEADER_FMT, header)
    body = _recv_exact(sock, length)
    return json.loads(body.decode("utf-8"))