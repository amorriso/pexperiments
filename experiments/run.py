from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

import yaml


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _safe_name(name: str) -> Path:
    path = Path(name)
    if path.is_absolute() or ".." in path.parts or not path.parts:
        raise ValueError(f"Artifact name must be a relative path: {name!r}")
    return path


class Run:
    """One experiment execution. Use as a context manager to finalize its manifest."""

    def __init__(self, script: str | os.PathLike[str], archive: str | os.PathLike[str],
                 params: str | os.PathLike[str] | None = None, run_id: str | None = None,
                 copy_source: bool = True, s3_endpoint_url: str | None = None):
        self.script = Path(script).resolve()
        if not self.script.is_file():
            raise FileNotFoundError(f"Experiment script not found: {self.script}")
        self.params = Path(params).resolve() if params else self.script.with_name(
            f"{self.script.stem}.params.yaml")
        if not self.params.is_file():
            raise FileNotFoundError(f"Parameters file not found: {self.params}")
        self.params_data = yaml.safe_load(self.params.read_text(encoding="utf-8")) or {}
        self.run_id = run_id or time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + uuid.uuid4().hex[:8]
        self.started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        self._manifest: dict[str, Any] = {
            "format": "experiment-archive-v1", "run_id": self.run_id,
            "started_at": self.started_at, "status": "RUNNING", "artifacts": [],
        }
        parsed = urlparse(str(archive))
        self._s3 = parsed.scheme == "s3"
        self._s3_bucket = parsed.netloc if self._s3 else None
        self._s3_prefix = parsed.path.strip("/") if self._s3 else ""
        self._endpoint = s3_endpoint_url or os.environ.get("EXPERIMENT_ARCHIVE_S3_ENDPOINT_URL")
        if self._s3 and not self._s3_bucket:
            raise ValueError("S3 archive location must look like s3://bucket/prefix")
        self._root = Path(archive).expanduser().resolve() if not self._s3 else None
        if self._root is not None:
            self._root.mkdir(parents=True, exist_ok=True)
            self._work = self._root / self.run_id
            resumed = self._work.exists()
            self._work.mkdir(parents=True, exist_ok=True)
        else:
            self._work = Path(tempfile.mkdtemp(prefix=f"experiment-{self.run_id}-"))
            resumed = False
        self.path = self._work
        self._cache_dir = self._work / ".cache"
        self._cache_dir.mkdir(exist_ok=True)
        self._manifest["script_sha256"] = _sha256(self.script)
        self._manifest["params_sha256"] = _sha256(self.params)
        old_manifest_path = self._work / "manifest.json"
        if resumed and old_manifest_path.exists():
            old_manifest = json.loads(old_manifest_path.read_text(encoding="utf-8"))
            if (old_manifest.get("script_sha256") != self._manifest["script_sha256"] or
                    old_manifest.get("params_sha256") != self._manifest["params_sha256"]):
                raise ValueError("Cannot resume this run_id: script or params have changed")
            self._manifest["artifacts"] = old_manifest.get("artifacts", [])
            self._manifest["resumed"] = True
        elif resumed:
            raise ValueError("Cannot resume run_id: archive directory exists without a manifest")
        if copy_source:
            self._copy_source(self.script, "source/script.py", "source")
            self._copy_source(self.params, "source/params.yaml", "parameters")
        self._manifest["python"] = __import__("sys").version
        self._manifest["working_directory"] = str(Path.cwd())

    def __enter__(self) -> "Run":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self._manifest["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        self._manifest["status"] = "FAILED" if exc_type else "COMPLETE"
        if exc:
            self._manifest["error"] = {"type": exc_type.__name__, "message": str(exc)}
        self._write_manifest()
        self._publish()
        return False

    def input(self, path: str | os.PathLike[str], name: str | None = None,
              copy: bool = True, optional: bool = False) -> Path | None:
        """Register an input. Copy it into this run by default; set copy=False for large data."""
        source = Path(path).expanduser().resolve()
        if not source.exists():
            if optional:
                self._manifest.setdefault("missing_optional_inputs", []).append(str(path))
                return None
            raise FileNotFoundError(source)
        if not source.is_file():
            raise ValueError(f"Input must be a file: {source}")
        if copy:
            target = self._work / "inputs" / _safe_name(name or source.name)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)
            archived = target
        else:
            archived = source
        self._manifest["artifacts"].append({
            "role": "input", "name": name or source.name,
            "path": str(archived.relative_to(self._work)) if copy else None,
            "original_path": str(source), "copied": copy, "size_bytes": source.stat().st_size,
            "sha256": _sha256(source),
        })
        return archived

    def output(self, path: str | os.PathLike[str], name: str | None = None) -> Path:
        """Archive an output file once it has been written; returns the archived path."""
        source = Path(path).expanduser().resolve()
        if not source.is_file():
            raise FileNotFoundError(f"Output file not found: {source}")
        target = self._work / "outputs" / _safe_name(name or source.name)
        target.parent.mkdir(parents=True, exist_ok=True)
        if source != target:
            shutil.copy2(source, target)
        self._register_file(target, str(target.relative_to(self._work)), "output")
        return target

    def write_json(self, name: str, value: Any) -> Path:
        """Write and archive a JSON output."""
        target = self._work / "outputs" / _safe_name(name)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self._register_file(target, str(target.relative_to(self._work)), "output")
        return target

    def cache_file(self, name: str, build: Callable[[Path], Any], key: str | None = None) -> Path:
        """Reuse or build a derived file. The cache key should identify all meaningful inputs."""
        relative = _safe_name(name)
        input_fingerprint = "".join(
            item["sha256"] for item in self._manifest["artifacts"] if item.get("role") == "input"
        )
        cache_key = key or hashlib.sha256(
            (self._manifest["script_sha256"] + self._manifest["params_sha256"] + input_fingerprint + str(relative)).encode()
        ).hexdigest()
        target = self._cache_dir / cache_key / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.is_file():
            reused = True
        else:
            build(target)
            if not target.is_file():
                raise RuntimeError("cache_file builder must create the supplied path")
            reused = False
        self._register_file(target, str(target.relative_to(self._work)), "cache", cache_key=cache_key, reused=reused)
        return target

    def _register_file(self, path: Path, name: str, role: str, **extra: Any) -> None:
        self._manifest["artifacts"].append({
            "role": role, "path": name, "size_bytes": path.stat().st_size,
            "sha256": _sha256(path), **extra,
        })

    def _copy_source(self, source: Path, name: str, role: str) -> None:
        target = self._work / name
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists():
            shutil.copy2(source, target)
        self._register_file(target, name, role)

    def _write_manifest(self) -> None:
        (self._work / "manifest.json").write_text(
            json.dumps(self._manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    def _publish(self) -> None:
        if not self._s3:
            return
        try:
            import boto3
        except ImportError as exc:
            raise RuntimeError("Install experiment-archive[s3] to write to an S3-compatible bucket") from exc
        client = boto3.client("s3", endpoint_url=self._endpoint)
        prefix = "/".join(part for part in (self._s3_prefix, self.run_id) if part)
        for file in self._work.rglob("*"):
            if file.is_file():
                key = "/".join(part for part in (prefix, file.relative_to(self._work).as_posix()) if part)
                client.upload_file(str(file), self._s3_bucket, key)


def start(script: str | os.PathLike[str], archive: str | os.PathLike[str],
          params: str | os.PathLike[str] | None = None, run_id: str | None = None,
          copy_source: bool = True, s3_endpoint_url: str | None = None) -> Run:
    """Start a run archive. ``archive`` can be a directory or ``s3://bucket/prefix``."""
    return Run(script, archive, params, run_id, copy_source, s3_endpoint_url)
