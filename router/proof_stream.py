"""Receive durable, versioned proof snapshots for one heavy attempt."""

import base64, hashlib, io_state, json, os, re, shutil, stat, tempfile
from contextlib import suppress
from typing import Callable, Optional, TypedDict, cast, final

from typed import Json


CHUNK_BYTES = 4 * 1024 * 1024
STREAM_LIMIT_BYTES = 64 * 1024 * 1024
STREAM_LIMIT_FILES = 128


Entry = TypedDict("Entry", {"path": str, "size": int, "version": Json})
Snapshot = TypedDict("Snapshot", {"path": str, "size": int, "version": Json, "sha256": str})
Chunk = TypedDict("Chunk", {"length": int, "sha256": str})
Partial = TypedDict("Partial", {"entry": Entry, "chunks": list[Chunk]})
Snapshots = TypedDict("Snapshots", {"schema": int, "complete": bool, "files": dict[str, Snapshot],
                                    "snapshots": list[Snapshot]})


class Journal(Partial, total=False):
    """parts/<key>.json: the received chunks of one entry, then the digest of the whole file once it is complete."""
    complete_sha256: str


class Manifest(Snapshots, total=False):
    """manifest.json of one attempt. An Entry is one proof file of a listing at one version, a Snapshot one received."""
    directories: list[str]
    fallback_paths: list[Json]
    missing_pulls: list[str]
    fallback: str
    final_files: list[str]


class ProofProtocolError(RuntimeError):
    """A proof listing, frame, journal, path or published file failed validation."""


class ProofUnavailable(ProofProtocolError):
    """The proof changed or is no longer available on the remote side."""


def _atomic_json(path: str, value: object) -> None:
    io_state.write_atomic(path, json.dumps(value, sort_keys=True, separators=(",", ":")).encode(), mode=0o600,
                          durable=True)


def _safe_path(path: object) -> list[str]:
    if not isinstance(path, str) or not path or path.startswith("/") or "\x00" in path:
        raise ProofProtocolError("invalid proof path")
    parts = path.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ProofProtocolError("invalid proof path")
    return parts


def _metadata(entry: Json) -> Entry:
    if not isinstance(entry, dict):
        raise ProofProtocolError("invalid proof metadata")
    path, size, version = entry.get("path"), entry.get("size"), entry.get("version")
    _safe_path(path)
    if not isinstance(size, int) or isinstance(size, bool) or size < 0 or version is None:
        raise ProofProtocolError("invalid proof version or size")
    try:
        json.dumps(version, sort_keys=True)
    except (TypeError, ValueError) as error:
        raise ProofProtocolError("invalid proof version") from error
    return {"path": cast(str, path), "size": size, "version": version}


def _hash_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(CHUNK_BYTES), b""):
            digest.update(block)
    return digest.hexdigest()


@final
class ProofReceiver:
    """Pull verified chunks via callbacks. Each instance owns one attempt directory.

    list_files() returns {files: [metadata], complete: bool}. read_chunk(path,
    version, offset, length) returns the corresponding checksummed frame. A
    later request at the next offset acknowledges a chunk after its fsync.
    Call sync() periodically. Call finish() after the job exits until it returns
    True. An exception leaves received data intact for the next receiver.
    """

    def __init__(self, directory: str, list_files: Callable[[], Json],
                 read_chunk: Callable[[str, Json, int, int], Json], files_dir: Optional[str] = None) -> None:
        self.directory = os.path.abspath(directory)
        self.list_files = list_files
        self.read_chunk = read_chunk
        self.partials: dict[str, tuple[Journal, int]] = {}
        self.files_dir = os.path.abspath(files_dir) if files_dir is not None else os.path.join(self.directory, "files")
        self.parts_dir = os.path.join(self.directory, "parts")
        self.blobs_dir = os.path.join(self.directory, "blobs")
        for path in (self.directory, self.files_dir, self.parts_dir, self.blobs_dir):
            os.makedirs(path, mode=0o700, exist_ok=True)
            if not stat.S_ISDIR(os.lstat(path).st_mode):
                raise ProofProtocolError("unsafe receiver directory")
        self.manifest_path = os.path.join(self.directory, "manifest.json")
        try:
            with open(self.manifest_path) as source:
                self.manifest = cast(Manifest, json.load(source))
        except FileNotFoundError:
            self.manifest: Manifest = {"schema": 1, "complete": False, "files": {}, "snapshots": []}
        if self.manifest.get("schema") != 1:
            raise ProofProtocolError("unsupported manifest schema")

    def _inventory(self) -> tuple[list[Entry], bool, list[str]]:
        result = self.list_files()
        if (not isinstance(result, dict) or result.get("error") or not isinstance(result.get("complete"), bool)
                or not isinstance(result.get("files"), list)):
            raise ProofProtocolError("invalid proof listing")
        missing = result.get("missing_pulls", [])
        if not isinstance(missing, list) or not all(isinstance(path, str) for path in missing):
            raise ProofProtocolError("invalid missing proof paths")
        directories = result.get("directories", [])
        if not isinstance(directories, list) or len(directories) > 512:
            raise ProofProtocolError("invalid proof directories")
        for directory in directories:
            _safe_path(directory)
        self.manifest["directories"] = sorted(set(cast("list[str]", directories)))
        fallback = result.get("fallback", [])
        if not isinstance(fallback, list):
            raise ProofProtocolError("invalid proof fallback")
        self.manifest["fallback_paths"] = fallback
        entries = [_metadata(row) for row in cast("list[Json]", result["files"])]
        if len({e["path"] for e in entries}) != len(entries):
            raise ProofProtocolError("duplicate proof path")
        return sorted(entries, key=lambda e: e["path"]), cast(bool, result["complete"]), cast("list[str]", missing)

    def _paths(self, entry: Entry) -> tuple[str, str]:
        key = hashlib.sha256(json.dumps(entry, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return os.path.join(self.parts_dir, key + ".part"), os.path.join(self.parts_dir, key + ".json")

    def _partial(self, entry: Entry) -> tuple[str, str, Journal, int]:
        part, journal = self._paths(entry)
        cached = self.partials.get(part)
        if cached and os.path.isfile(part) and os.path.getsize(part) == cached[1]:
            return part, journal, cached[0], cached[1]
        try:
            with open(journal) as source:
                saved = cast(Journal, json.load(source))
        except FileNotFoundError:
            saved: Journal = {"entry": entry, "chunks": []}
        if saved.get("entry") != entry or not isinstance(cast(object, saved.get("chunks")), list):
            raise ProofProtocolError("invalid partial journal")
        offset = 0
        with open(part, "a+b") as stream:
            stream.seek(0)
            for chunk in saved["chunks"]:
                length = chunk.get("length")
                if not isinstance(cast(object, length), int) or length <= 0 or length > CHUNK_BYTES:
                    raise ProofProtocolError("invalid partial chunk")
                data = stream.read(length)
                if len(data) != length or hashlib.sha256(data).hexdigest() != chunk.get("sha256"):
                    raise ProofProtocolError("partial chunk checksum mismatch")
                offset += length
            if offset > entry["size"]:
                raise ProofProtocolError("partial exceeds snapshot size")
            stream.truncate(offset)
            stream.flush()
            os.fsync(stream.fileno())
        self.partials[part] = (saved, offset)
        return part, journal, saved, offset

    def _receive(self, entry: Entry) -> bool:
        part, journal = self._paths(entry)
        with suppress(FileNotFoundError):
            with open(journal) as source:
                previous = cast(Journal, json.load(source))
            digest = previous.get("complete_sha256")
            blob = os.path.join(self.blobs_dir, digest) if isinstance(digest, str) and re.fullmatch(r"[a-f0-9]{64}", digest) else None
            if (previous.get("entry") == entry and blob and os.path.isfile(blob)
                    and os.path.getsize(blob) == entry["size"] and _hash_file(blob) == digest):
                self._commit(entry, blob, cast(str, digest))
                return True
        part, journal, saved, offset = self._partial(entry)
        if offset < entry["size"]:
            response = self.read_chunk(entry["path"], entry["version"], offset, CHUNK_BYTES)
            if isinstance(response, dict) and response.get("error") in ("proof_unavailable", "version_changed"):
                raise ProofUnavailable("proof changed or is unavailable")
            if not isinstance(response, dict) or response.get("error"):
                raise ProofProtocolError("proof read failed or version changed")
            try:
                data = base64.b64decode(cast(str, response["data"]), validate=True)
            except (KeyError, ValueError, TypeError) as error:
                raise ProofProtocolError("invalid proof frame") from error
            if (response.get("path") != entry["path"] or response.get("version") != entry["version"]
                    or response.get("size") != entry["size"] or response.get("offset") != offset
                    or response.get("next_offset") != offset + len(data)
                    or not data or len(data) > CHUNK_BYTES or offset + len(data) > entry["size"]
                    or hashlib.sha256(data).hexdigest() != response.get("sha256")):
                raise ProofProtocolError("proof frame failed validation")
            with open(part, "ab") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            saved["chunks"].append({"length": len(data), "sha256": cast(str, response["sha256"])})
            _atomic_json(journal, saved)
            offset += len(data)
            self.partials[part] = (saved, offset)
        if offset != entry["size"]:
            return False
        digest = _hash_file(part)
        blob = os.path.join(self.blobs_dir, digest)
        saved["complete_sha256"] = digest
        _atomic_json(journal, saved)
        os.replace(part, blob)
        self.partials.pop(part, None)
        io_state.sync_folder(self.blobs_dir)
        self._commit(entry, blob, digest)
        return True

    def _commit(self, entry: Entry, blob: str, digest: str) -> None:
        self._publish(blob, entry["path"])
        record: Snapshot = {**entry, "sha256": digest}
        self.manifest["files"][entry["path"]] = record
        if record not in self.manifest["snapshots"]:
            self.manifest["snapshots"].append(record)
        self.manifest["complete"] = False
        _atomic_json(self.manifest_path, self.manifest)

    def _publish(self, blob: str, path: str) -> None:
        parts = _safe_path(path)
        parent = self.files_dir
        for component in parts[:-1]:
            parent = os.path.join(parent, component)
            with suppress(FileExistsError):
                os.mkdir(parent, 0o700)
            if not stat.S_ISDIR(os.lstat(parent).st_mode):
                raise ProofProtocolError("unsafe proof directory")
        target = os.path.join(parent, parts[-1])
        if os.path.islink(target):
            raise ProofProtocolError("unsafe proof target")
        fd, temporary = tempfile.mkstemp(prefix=".proof-", dir=parent)
        with os.fdopen(fd, "wb") as dest, open(blob, "rb") as source:
            shutil.copyfileobj(source, dest, CHUNK_BYTES)
            dest.flush()
            os.fsync(dest.fileno())
        os.replace(temporary, target)
        io_state.sync_folder(parent)

    def _is_received(self, entry: Entry) -> bool:
        saved = self.manifest["files"].get(entry["path"])
        parts = _safe_path(entry["path"])
        target = self.files_dir
        for component in parts:
            target = os.path.join(target, component)
            if os.path.islink(target):
                raise ProofProtocolError("unsafe proof target")
        return bool(saved and all(saved.get(k) == entry[k] for k in ("path", "size", "version"))
                    and os.path.isfile(target))

    def sync(self) -> int:
        if self.manifest.get("complete"):
            self.manifest["complete"] = False
            _atomic_json(self.manifest_path, self.manifest)
        entries, complete, missing = self._inventory()
        self.manifest["missing_pulls"] = missing
        if not complete or len(entries) > STREAM_LIMIT_FILES:
            self.manifest["fallback"] = "listing limit"
            _atomic_json(self.manifest_path, self.manifest)
            return 1
        used = 0
        for base in (self.directory, self.files_dir):
            for parent, _, files in os.walk(base):
                for filename in files:
                    with suppress(OSError):
                        used += os.lstat(os.path.join(parent, filename)).st_size
        for entry in entries:
            if not self._is_received(entry):
                if used + entry["size"] * 3 > STREAM_LIMIT_BYTES:
                    self.manifest["fallback"] = "byte limit"
                    _atomic_json(self.manifest_path, self.manifest)
                    return 1
                used += entry["size"] * 3
                with suppress(ProofUnavailable):
                    self._receive(entry)
        _atomic_json(self.manifest_path, self.manifest)
        return sum(not self._is_received(entry) for entry in entries) + int(not complete)

    def finish(self) -> bool:
        if self.sync():
            return False
        entries, complete, missing = self._inventory()
        if not complete or any(not self._is_received(entry) for entry in entries):
            self.manifest["missing_pulls"] = missing
            _atomic_json(self.manifest_path, self.manifest)
            return False
        for entry in entries:
            target = os.path.join(self.files_dir, *_safe_path(entry["path"]))
            if _hash_file(target) != self.manifest["files"][entry["path"]]["sha256"]:
                raise ProofProtocolError("published proof checksum mismatch")
        self.manifest["final_files"] = [e["path"] for e in entries]
        self.manifest["missing_pulls"] = missing
        self.manifest["complete"] = True
        _atomic_json(self.manifest_path, self.manifest)
        return True

    def statistics(self) -> dict[str, object]:
        chunks: list[Chunk] = []
        for name in os.listdir(self.parts_dir):
            if not name.endswith(".json"):
                continue
            try:
                with open(os.path.join(self.parts_dir, name)) as source:
                    chunks.extend(cast(Journal, json.load(source)).get("chunks", []))
            except (OSError, ValueError, AttributeError):
                continue
        return {"streamed_files": len(self.manifest["snapshots"]), "streamed_chunks": len(chunks),
                "streamed_bytes": sum(c.get("length", 0) for c in chunks),
                "proof_complete": bool(self.manifest.get("complete") and not self.manifest.get("missing_pulls") and not self.manifest.get("fallback_paths")),
                "missing_pulls": self.manifest.get("missing_pulls", []), "proof_manifest": self.manifest_path}
