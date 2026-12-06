from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping
from urllib.parse import urlparse

import yaml


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _json_hash(value: Any) -> str:
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()
    return hashlib.sha256(data).hexdigest()


def _jsonable(value: Any) -> Any:
    """Normalize YAML values such as dates to stable JSON-compatible values."""
    return json.loads(json.dumps(value, default=str))


def _safe_name(name: str | os.PathLike[str]) -> Path:
    path = Path(name)
    if path.is_absolute() or ".." in path.parts or not path.parts:
        raise ValueError(f"Artifact name must be a relative path: {name!r}")
    return path


class Run:
    """One experiment execution with hash-checked artifact reuse."""

    def __init__(self, script: str | os.PathLike[str], archive: str | os.PathLike[str] | None = None,
                 params: str | os.PathLike[str] | None = None, run_id: str | None = None,
                 copy_source: bool = True, s3_endpoint_url: str | None = None):
        self.script = Path(script).resolve()
        if not self.script.is_file():
            raise FileNotFoundError(f"Experiment script not found: {self.script}")
        self.params_file = Path(params).resolve() if params else self.script.with_name(
            f"{self.script.stem}.params.yaml")
        if not self.params_file.is_file():
            raise FileNotFoundError(f"Parameters file not found: {self.params_file}")
        self.params_data = _jsonable(yaml.safe_load(self.params_file.read_text(encoding="utf-8")) or {})
        if not isinstance(self.params_data, dict):
            raise ValueError("The params YAML must contain a mapping of parameter names to values")
        if archive is None:
            archive = self.params_data.get("archive") or self.params_data.get("archive-location")
        if archive is None:
            raise ValueError("Provide archive=... or set 'archive' in the params YAML")
        run_again_value = self.params_data.get("run-again", False)
        if not isinstance(run_again_value, bool):
            raise ValueError("'run-again' must be a YAML true/false value")
        self.run_again = run_again_value
        self.run_id = run_id or time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + uuid.uuid4().hex[:8]
        self.started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        parsed = urlparse(str(archive))
        self._s3 = parsed.scheme == "s3"
        self._bucket = parsed.netloc if self._s3 else None
        self._prefix = parsed.path.strip("/") if self._s3 else ""
        self._endpoint = s3_endpoint_url or os.environ.get("EXPERIMENT_ARCHIVE_S3_ENDPOINT_URL")
        self._client = None
        if self._s3:
            if not self._bucket:
                raise ValueError("S3 archive location must look like s3://bucket/prefix")
            try:
                import boto3
                from botocore.config import Config
            except ImportError as exc:
                raise RuntimeError("Install experiment-archive[s3] to use an S3-compatible archive") from exc
            self._client = boto3.client(
                "s3", endpoint_url=self._endpoint,
                config=Config(s3={"addressing_style": "path"}),
            )
            self._root = None
            self._work = Path(tempfile.mkdtemp(prefix=f"experiment-{self.run_id}-"))
        else:
            self._root = Path(archive).expanduser().resolve()
            self._root.mkdir(parents=True, exist_ok=True)
            self._work = self._root / self.run_id
            if self._work.exists():
                raise FileExistsError(f"Run directory already exists: {self._work}")
            self._work.mkdir(parents=True)
        self.path = self._work
        self._cache_dir = self._work / ".cache"
        self._cache_dir.mkdir(exist_ok=True)
        self._scratch = Path(tempfile.mkdtemp(prefix=f"experiment-previous-{self.run_id}-"))
        self._script_hash = _sha256(self.script)
        self._script_identity = _json_hash(str(self.script))
        self._params_hash = _sha256(self.params_file)
        self._previous = self._find_previous() if self.run_again else None
        self._old_artifacts = self._artifact_map(self._previous["manifest"]) if self._previous else {}
        self._integrity_changes = self._find_modified_artifacts()
        self._registered: dict[str, dict[str, Any]] = {}
        self._manifest: dict[str, Any] = {
            "format": "experiment-archive-v2", "run_id": self.run_id,
            "started_at": self.started_at, "status": "RUNNING", "artifacts": [],
            "script_name": self.script.name, "script_identity": self._script_identity,
            "script_sha256": self._script_hash, "params_sha256": self._params_hash,
            "params": self.params_data, "params_changes": self._params_diff(),
            "integrity_changes": self._integrity_changes, "run_again": self.run_again,
            "reused": [], "rebuilt": [], "python": sys.version,
            "working_directory": str(Path.cwd()),
        }
        if self._previous:
            self._manifest["previous_run_id"] = self._previous["manifest"].get("run_id")
        if copy_source:
            self._copy_source(self.script, "source/script.py", "source")
            self._copy_source(self.params_file, "source/params.yaml", "parameters")

    @property
    def changes(self) -> dict[str, Any]:
        """Explain parameter edits, modified prior artifacts, and selected prior run."""
        return {
            "previous_run_id": self._manifest.get("previous_run_id"),
            "params": self._manifest["params_changes"],
            "modified_artifacts": self._integrity_changes,
        }

    @property
    def reused_steps(self) -> list[str]:
        return list(self._manifest["reused"])

    @property
    def rebuilt_steps(self) -> list[str]:
        return list(self._manifest["rebuilt"])

    def __enter__(self) -> "Run":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self._manifest["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        self._manifest["status"] = "FAILED" if exc_type else "COMPLETE"
        if exc:
            self._manifest["error"] = {"type": exc_type.__name__}
        self._write_manifest()
        self._publish()
        return False

    def input(self, path: str | os.PathLike[str], name: str | None = None,
              copy: bool = True, optional: bool = False) -> Path | None:
        """Register a file input; copy its bytes by default, or record a hash-only reference."""
        source = Path(path).expanduser().resolve()
        logical_name = name or source.name
        if not source.exists():
            if optional:
                self._manifest.setdefault("missing_optional_inputs", []).append(logical_name)
                return None
            raise FileNotFoundError(source)
        if not source.is_file():
            raise ValueError(f"Input must be a file: {source}")
        digest = _sha256(source)
        archived = source
        relative = None
        if copy:
            archived = self._work / "inputs" / _safe_name(logical_name)
            archived.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, archived)
            relative = archived.relative_to(self._work).as_posix()
        record = {"role": "input", "logical_name": logical_name, "path": relative,
                  "original_path": str(source), "copied": copy, "size_bytes": source.stat().st_size,
                  "sha256": digest, "fingerprint": digest}
        self._manifest["artifacts"].append(record)
        self._registered[logical_name] = record
        return archived

    def derive(self, name: str, output: str | os.PathLike[str],
               build: Callable[[Path], Any], depends_on: Iterable[str | os.PathLike[str]] = (),
               params: Mapping[str, Any] | None = None, version: str = "1") -> Path:
        """Create a file artifact, reusing it if its code, declared params and inputs still match.

        ``depends_on`` accepts registered input names or paths returned by ``input``/``derive``.
        List every upstream artifact that affects this output. ``params`` should contain only
        the YAML values this particular step uses so unrelated edits do not invalidate it.
        """
        relative = _safe_name(output)
        dependency_state = []
        for dependency in depends_on:
            if isinstance(dependency, os.PathLike) or (isinstance(dependency, str) and Path(dependency).exists()):
                dep_path = Path(dependency).resolve()
                if not dep_path.is_file():
                    raise FileNotFoundError(dep_path)
                dependency_state.append({"name": dep_path.name, "sha256": _sha256(dep_path)})
            elif str(dependency) in self._registered:
                record = self._registered[str(dependency)]
                dependency_state.append({"name": str(dependency), "sha256": record["sha256"]})
            else:
                raise KeyError(f"Unknown dependency {dependency!r}; register it with run.input first")
        fingerprint = _json_hash({"script": self._script_hash, "version": version,
                                  "dependencies": dependency_state, "params": params or {}})
        destination = self._cache_dir / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        previous = self._old_artifacts.get(f"cache:{name}")
        reused = False
        dependency_names = {item.get("name") for item in dependency_state}
        archive_metadata_changed = any(name in self._integrity_changes for name in ("source", "parameters"))
        changed_dependency = bool(dependency_names.intersection(self._integrity_changes))
        if (previous and previous.get("fingerprint") == fingerprint and
                not archive_metadata_changed and not changed_dependency and
                self._previous_artifact_is_intact(previous)):
            prior_path = self._materialize_previous(previous)
            if prior_path:
                shutil.copy2(prior_path, destination)
                reused = True
        if not reused:
            build(destination)
            if not destination.is_file():
                raise RuntimeError(f"Builder for {name!r} did not create {destination}")
            self._manifest["rebuilt"].append(name)
        else:
            self._manifest["reused"].append(name)
        digest = _sha256(destination)
        record = {"role": "cache", "logical_name": name,
                  "path": destination.relative_to(self._work).as_posix(),
                  "size_bytes": destination.stat().st_size, "sha256": digest,
                  "fingerprint": fingerprint, "dependencies": dependency_state,
                  "params": _jsonable(dict(params or {})), "reused": reused}
        self._manifest["artifacts"].append(record)
        self._registered[name] = record
        return destination

    def cache_file(self, name: str, build: Callable[[Path], Any], key: str | None = None,
                   depends_on: Iterable[str | os.PathLike[str]] = (),
                   params: Mapping[str, Any] | None = None) -> Path:
        """Compatibility helper; prefer ``derive`` to declare dependencies and YAML params."""
        if key is not None:
            params = {**(params or {}), "cache-key": key}
        return self.derive(name, name, build, depends_on=depends_on, params=params)

    def output(self, path: str | os.PathLike[str], name: str | None = None) -> Path:
        """Copy and checksum a finished output file into this run archive."""
        source = Path(path).expanduser().resolve()
        if not source.is_file():
            raise FileNotFoundError(f"Output file not found: {source}")
        relative = _safe_name(name or source.name)
        target = self._work / "outputs" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if source != target:
            shutil.copy2(source, target)
        digest = _sha256(target)
        record = {"role": "output", "logical_name": name or source.name,
                  "path": target.relative_to(self._work).as_posix(), "size_bytes": target.stat().st_size,
                  "sha256": digest, "fingerprint": digest}
        self._manifest["artifacts"].append(record)
        self._registered[record["logical_name"]] = record
        return target

    def write_json(self, name: str, value: Any) -> Path:
        target = self._work / "outputs" / _safe_name(name)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.output(target, name)
        return target

    def _find_previous(self) -> dict[str, Any] | None:
        candidates: list[dict[str, Any]] = []
        if self._root is not None:
            for manifest_path in self._root.glob("*/manifest.json"):
                try:
                    data = json.loads(manifest_path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if (data.get("status") == "COMPLETE" and
                        data.get("script_identity") == self._script_identity):
                    candidates.append({"manifest": data, "local_dir": manifest_path.parent})
        else:
            assert self._client is not None
            prefix = f"{self._prefix}/" if self._prefix else ""
            paginator = self._client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
                for item in page.get("Contents", []):
                    key = item["Key"]
                    if not key.endswith("/manifest.json"):
                        continue
                    data = json.loads(self._client.get_object(Bucket=self._bucket, Key=key)["Body"].read())
                    if (data.get("status") == "COMPLETE" and
                            data.get("script_identity") == self._script_identity):
                        candidates.append({"manifest": data, "s3_prefix": key[:-len("manifest.json")]})
        if not candidates:
            return None
        candidates.sort(key=lambda item: item["manifest"].get("started_at", ""))
        return candidates[-1]

    @staticmethod
    def _artifact_map(manifest: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
        if not manifest:
            return {}
        return {f"{item.get('role')}:{item.get('logical_name')}": item
                for item in manifest.get("artifacts", []) if item.get("logical_name")}

    def _params_diff(self) -> dict[str, dict[str, Any]]:
        if not self._previous:
            return {}
        old = self._previous["manifest"].get("params", {})
        new = self.params_data
        keys = set(old) | set(new)
        return {key: {"before": old.get(key), "after": new.get(key)} for key in sorted(keys)
                if key not in {"run-again", "archive", "archive-location"} and old.get(key) != new.get(key)}

    def _find_modified_artifacts(self) -> list[str]:
        changes = []
        if not self._previous:
            return changes
        for artifact in self._previous["manifest"].get("artifacts", []):
            if not artifact.get("path"):
                continue
            if self._previous.get("local_dir"):
                candidate = self._previous["local_dir"] / artifact["path"]
                if not candidate.is_file() or _sha256(candidate) != artifact.get("sha256"):
                    changes.append(artifact.get("logical_name") or artifact["path"])
            else:
                key = self._previous["s3_prefix"] + artifact["path"]
                try:
                    head = self._client.head_object(Bucket=self._bucket, Key=key)
                except Exception:
                    changes.append(artifact.get("logical_name") or artifact["path"])
                    continue
                if head.get("Metadata", {}).get("sha256") != artifact.get("sha256"):
                    changes.append(artifact.get("logical_name") or artifact["path"])
        return changes

    def _previous_artifact_is_intact(self, artifact: dict[str, Any]) -> bool:
        if artifact.get("logical_name") in self._integrity_changes:
            return False
        if self._previous and self._previous.get("local_dir"):
            candidate = self._previous["local_dir"] / artifact.get("path", "")
            return candidate.is_file() and _sha256(candidate) == artifact.get("sha256")
        return True

    def _materialize_previous(self, artifact: dict[str, Any]) -> Path | None:
        relative = artifact.get("path")
        if not relative:
            return None
        if self._previous.get("local_dir"):
            source = self._previous["local_dir"] / relative
            return source if source.is_file() else None
        target = self._scratch / _safe_name(relative)
        target.parent.mkdir(parents=True, exist_ok=True)
        key = self._previous["s3_prefix"] + relative
        response = self._client.get_object(Bucket=self._bucket, Key=key)
        with target.open("wb") as stream:
            shutil.copyfileobj(response["Body"], stream)
        if _sha256(target) != artifact.get("sha256"):
            target.unlink(missing_ok=True)
            self._integrity_changes.append(artifact.get("logical_name") or relative)
            return None
        return target

    def _copy_source(self, source: Path, name: str, role: str) -> None:
        target = self._work / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
        digest = _sha256(target)
        self._manifest["artifacts"].append({"role": role, "logical_name": role,
            "path": name, "size_bytes": target.stat().st_size, "sha256": digest,
            "fingerprint": digest})

    def _write_manifest(self) -> None:
        (self._work / "manifest.json").write_text(
            json.dumps(self._manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    def _publish(self) -> None:
        if not self._s3:
            return
        assert self._client is not None
        prefix = "/".join(part for part in (self._prefix, self.run_id) if part)
        for file in self._work.rglob("*"):
            if file.is_file():
                key = "/".join(part for part in (prefix, file.relative_to(self._work).as_posix()) if part)
                self._client.upload_file(str(file), self._bucket, key,
                                         ExtraArgs={"Metadata": {"sha256": _sha256(file)}})


def start(script: str | os.PathLike[str], archive: str | os.PathLike[str] | None = None,
          params: str | os.PathLike[str] | None = None, run_id: str | None = None,
          copy_source: bool = True, s3_endpoint_url: str | None = None) -> Run:
    """Start a run. Archive may be a local directory or ``s3://bucket/prefix``.

    With ``run-again: true`` in the params YAML, the latest complete archive under
    that location is diffed and intact, fingerprint-matching derived artifacts are reused.
    """
    return Run(script, archive, params, run_id, copy_source, s3_endpoint_url)
