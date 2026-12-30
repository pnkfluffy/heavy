import gzip
import re
from pathlib import Path

ASSETS = Path(__file__).resolve().parents[1]
FIXED = {
    "/healthz": (200, b"ok\n", "text/plain"),
    "/favicon.png": (200, (ASSETS / "favicon.png").read_bytes(), "image/png"),
    "/favicon.svg": (200, (ASSETS / "favicon.svg").read_bytes(), "image/svg+xml"),
}
CODED = {("GET", 200, "text/html"), ("GET", 200, "application/json")}
ACCEPTS_GZIP = re.compile(r"(?:^|,)\s*gzip\s*(?:;\s*q=(?:1(?:\.0+)?|0?\.0*[1-9]\d*)\s*)?(?:,|$)", re.IGNORECASE)
VARY = ("Vary", "Accept-Encoding")


def response(path: str) -> tuple[int, bytes, str]:
    return FIXED.get(path, (404, b"not found\n", "text/plain"))


def coded(method: str, code: int, body: bytes, ctype: str, accept: str) -> tuple[bytes, tuple[tuple[str, str], ...]]:
    """The body as sent to a client with this Accept-Encoding, and the headers that say so."""
    if (method, code, ctype.partition(";")[0].strip().lower()) not in CODED:
        return body, ()
    if not ACCEPTS_GZIP.search(accept):
        return body, (VARY,)
    return gzip.compress(body, compresslevel=4), (VARY, ("Content-Encoding", "gzip"))
