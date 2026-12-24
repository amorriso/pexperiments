from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping
from urllib.parse import urlparse

import yaml


def _copy_archive_file(source: str | os.PathLike[str], target: Path) -> None:
    """Require the bytes, but allow shares that restrict metadata updates."""
    shutil.copyfile(source, target)
    try:
        shutil.copystat(source, target)
    except OSError as exc:
        if not isinstance(exc, PermissionError) and exc.errno not in {
            errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS,
        }:
            raise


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
        self.started_at_ns = time.time_ns()
        self.started_at = datetime.fromtimestamp(self.started_at_ns / 1_000_000_000, timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        parsed = urlparse(str(archive))
        self._s3 = parsed.scheme == "s3"
        self._bucket = parsed.netloc if self._s3 else None
        self._prefix = parsed.path.strip("/") if self._s3 else ""
        self._endpoint = s3_endpoint_url or os.environ.get("PEXPERIMENTS_S3_ENDPOINT_URL")
        self._client = None
        if self._s3:
            if not self._bucket:
                raise ValueError("S3 archive location must look like s3://bucket/prefix")
            try:
                import boto3
                from botocore.config import Config
            except ImportError as exc:
                raise RuntimeError("Install pexperiments[s3] to use an S3-compatible archive") from exc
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
        self._shared_paths: dict[str, dict[str, Any]] = {}
        self._manifest_lock = threading.RLock()
        self._manifest: dict[str, Any] = {
            "format": "pexperiments-run-v1", "run_id": self.run_id,
            "started_at": self.started_at, "started_at_ns": self.started_at_ns,
            "status": "RUNNING", "artifacts": [],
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
        self._checkpoint([item["path"] for item in self._manifest["artifacts"]
                          if item.get("path")])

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
        try:
            self._write_manifest()
            self._publish()
        finally:
            shutil.rmtree(self._scratch, ignore_errors=True)
        return False

    def shared_cache(self, location, *, s3_endpoint_url=None):
        """Open an explicitly located cache shared across experiment runs."""
        from .shared import SharedCache
        return SharedCache(self, location, s3_endpoint_url=s3_endpoint_url)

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
            _copy_archive_file(source, archived)
            relative = archived.relative_to(self._work).as_posix()
        record = {"role": "input", "logical_name": logical_name, "path": relative,
                  "original_path": str(source), "copied": copy, "size_bytes": source.stat().st_size,
                  "sha256": digest, "fingerprint": digest}
        self._manifest["artifacts"].append(record)
        self._registered[logical_name] = record
        self._checkpoint([relative] if relative else [])
        return archived

    def derive(self, name: str, output: str | os.PathLike[str],
               build: Callable[[Path], Any], depends_on: Iterable[str | os.PathLike[str]] = (),
               params: Mapping[str, Any] | None = None, version: str = "1",
               force: bool = False) -> Path:
        """Create a file artifact, reusing it if its code, declared params and inputs still match.

        ``depends_on`` accepts registered input names or paths returned by ``input``/``derive``.
        List every upstream artifact that affects this output. ``params`` should contain only
        the YAML values this particular step uses so unrelated edits do not invalidate it.
        Set ``force=True`` to rebuild while retaining its normal fingerprint for later reuse.
        """
        relative = _safe_name(output)
        dependency_state = self._dependency_state(depends_on)
        fingerprint = self._fingerprint(dependency_state, params, version)
        destination = self._cache_dir / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        previous = self._old_artifacts.get(f"cache:{name}")
        reused = False
        rebuild_reasons = self._rebuild_reasons(
            previous, dependency_state, params, version, force)
        dependency_names = {item.get("name") for item in dependency_state}
        archive_metadata_changed = any(name in self._integrity_changes for name in ("source", "parameters"))
        changed_dependency = bool(dependency_names.intersection(self._integrity_changes))
        if (not force and previous and previous.get("fingerprint") == fingerprint and
                not archive_metadata_changed and not changed_dependency and
                self._previous_artifact_is_intact(previous)):
            prior_path = self._materialize_previous(previous)
            if prior_path:
                _copy_archive_file(prior_path, destination)
                reused = True
        if not reused:
            build(destination)
            if not destination.is_file():
                raise RuntimeError(f"Builder for {name!r} did not create {destination}")
            self._manifest["rebuilt"].append(name)
            if not rebuild_reasons:
                rebuild_reasons = ["cache_unavailable"]
        else:
            self._manifest["reused"].append(name)
            rebuild_reasons = []
        digest = _sha256(destination)
        record = {"role": "cache", "logical_name": name,
                  "path": destination.relative_to(self._work).as_posix(),
                  "size_bytes": destination.stat().st_size, "sha256": digest,
                  "fingerprint": fingerprint, "dependencies": dependency_state,
                  "params": _jsonable(dict(params or {})), "version": version,
                  "reused": reused, "rebuild_reasons": rebuild_reasons}
        self._manifest["artifacts"].append(record)
        self._registered[name] = record
        self._checkpoint([record["path"]])
        return destination

    def derive_many(self, items: Iterable[Any], *, name: Callable[[Any], str],
                    output: Callable[[Any], str | os.PathLike[str]],
                    build: Callable[[Any], Any],
                    params: Callable[[Any], Mapping[str, Any]] | Mapping[str, Any] | None = None,
                    depends_on: Iterable[str | os.PathLike[str]] = (),
                    version: str = "1", max_workers: int = 1,
                    force: bool = False) -> dict[Any, Path]:
        """Build or reuse many independent file artifacts with bounded concurrency.

        ``build(item)`` may return bytes, text, or a path to a file. Reusable
        artifacts are resolved before builders are called, so expensive work is
        not scheduled for cache hits. Each completed artifact is checkpointed
        immediately and can be reused after an interrupted run. ``force=True``
        rebuilds each item without changing its fingerprint for the next run.
        """
        if max_workers < 1:
            raise ValueError("max_workers must be positive")
        items = list(items)
        if len({name(item) for item in items}) != len(items):
            raise ValueError("derive_many artifact names must be unique")
        common_dependencies = self._dependency_state(depends_on)
        results: dict[Any, Path] = {}
        pending = []
        for item in items:
            item_name = name(item)
            relative = _safe_name(output(item))
            item_params = params(item) if callable(params) else params or {}
            dependency_state = list(common_dependencies)
            fingerprint = self._fingerprint(dependency_state, item_params, version)
            previous = self._old_artifacts.get(f"cache:{item_name}")
            rebuild_reasons = self._rebuild_reasons(
                previous, dependency_state, item_params, version, force)
            can_reuse = (
                not force
                and previous is not None
                and previous.get("fingerprint") == fingerprint
                and not any(key in self._integrity_changes for key in ("source", "parameters"))
                and not {dependency.get("name") for dependency in dependency_state}.intersection(
                    self._integrity_changes)
                and self._previous_artifact_is_intact(previous)
            )
            destination = self._cache_dir / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            reused = False
            if can_reuse:
                old_path = self._materialize_previous(previous)
                if old_path:
                    _copy_archive_file(old_path, destination)
                    reused = True
            if reused:
                record = self._cache_record(item_name, destination, fingerprint,
                                            dependency_state, item_params, version, True, [])
                self._register_cache_record(record)
                results[item] = destination
            else:
                pending.append((item, item_name, destination, fingerprint,
                                dependency_state, item_params, rebuild_reasons))

        failures = []
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {}
            for entry in pending:
                futures[executor.submit(build, entry[0])] = entry
            for future in as_completed(futures):
                item, item_name, destination, fingerprint, dependency_state, item_params, rebuild_reasons = futures[future]
                try:
                    built = future.result()
                    self._write_derived_value(destination, built)
                    if not destination.is_file():
                        raise RuntimeError(f"Builder for {item_name!r} did not create an artifact")
                    record = self._cache_record(item_name, destination, fingerprint,
                                                dependency_state, item_params, version, False,
                                                rebuild_reasons or ["cache_unavailable"])
                    self._register_cache_record(record)
                    results[item] = destination
                except Exception as error:
                    failures.append(error)
        if failures:
            raise failures[0]
        return results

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
            _copy_archive_file(source, target)
        digest = _sha256(target)
        record = {"role": "output", "logical_name": name or source.name,
                  "path": target.relative_to(self._work).as_posix(), "size_bytes": target.stat().st_size,
                  "sha256": digest, "fingerprint": digest}
        self._manifest["artifacts"].append(record)
        self._registered[record["logical_name"]] = record
        self._checkpoint([record["path"]])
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
                if (data.get("status") in {"COMPLETE", "FAILED", "RUNNING"} and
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
                    if (data.get("status") in {"COMPLETE", "FAILED", "RUNNING"} and
                            data.get("script_identity") == self._script_identity):
                        candidates.append({"manifest": data, "s3_prefix": key[:-len("manifest.json")]})
        if not candidates:
            return None
        def started_order(item):
            manifest = item["manifest"]
            if isinstance(manifest.get("started_at_ns"), int):
                return manifest["started_at_ns"]
            try:
                return int(datetime.fromisoformat(
                    manifest.get("started_at", "").replace("Z", "+00:00")
                ).timestamp() * 1_000_000_000)
            except (TypeError, ValueError, OverflowError):
                return 0
        candidates.sort(key=started_order)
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
        _copy_archive_file(source, target)
        digest = _sha256(target)
        self._manifest["artifacts"].append({"role": role, "logical_name": role,
            "path": name, "size_bytes": target.stat().st_size, "sha256": digest,
            "fingerprint": digest})

    def _fingerprint(self, dependency_state: list[dict[str, Any]],
                     params: Mapping[str, Any] | None, version: str) -> str:
        return _json_hash({"script": self._script_hash, "version": version,
                           "dependencies": dependency_state, "params": params or {}})

    def _rebuild_reasons(self, previous: dict[str, Any] | None,
                         dependencies: list[dict[str, Any]],
                         params: Mapping[str, Any] | None, version: str,
                         force: bool) -> list[str]:
        """Return the cache-miss causes visible from the current and prior manifests."""
        if force:
            return ["forced"]
        if previous is None:
            return ["new_artifact"]
        reasons = []
        previous_manifest = self._previous["manifest"] if self._previous else {}
        if previous_manifest.get("script_sha256") != self._script_hash:
            reasons.append("script_changed")
        if previous_manifest.get("params_sha256") != self._params_hash:
            reasons.append("parameter_file_changed")
        if _jsonable(dict(previous.get("params", {}))) != _jsonable(dict(params or {})):
            reasons.append("parameters_changed")
        old_dependencies = previous.get("dependencies")
        if old_dependencies is not None and old_dependencies != dependencies:
            reasons.append("dependencies_changed")
        if previous.get("version") is not None and str(previous["version"]) != str(version):
            reasons.append("version_changed")
        if previous.get("logical_name") in self._integrity_changes:
            reasons.append("artifact_modified")
        elif not self._previous_artifact_is_intact(previous):
            reasons.append("artifact_modified")
        return reasons

    def _dependency_state(self, dependencies: Iterable[str | os.PathLike[str]]) -> list[dict[str, Any]]:
        state = []
        for dependency in dependencies:
            if isinstance(dependency, os.PathLike) or (
                    isinstance(dependency, str) and Path(dependency).exists()):
                dep_path = Path(dependency).resolve()
                if not dep_path.is_file():
                    raise FileNotFoundError(dep_path)
                shared = self._shared_paths.get(str(dep_path))
                digest = _sha256(dep_path)
                if shared:
                    if digest != shared["sha256"]:
                        raise ValueError(f"Shared artifact was modified: {shared['name']}")
                    state.append({**shared, "sha256": digest})
                else:
                    state.append({"name": dep_path.name, "sha256": digest})
            elif str(dependency) in self._registered:
                record = self._registered[str(dependency)]
                state.append({"name": str(dependency), "sha256": record["sha256"]})
            else:
                raise KeyError(f"Unknown dependency {dependency!r}; register it with run.input first")
        return state

    @staticmethod
    def _write_derived_value(destination: Path, value: Any) -> None:
        if isinstance(value, bytes):
            destination.write_bytes(value)
        elif isinstance(value, str):
            destination.write_text(value, encoding="utf-8")
        elif isinstance(value, os.PathLike):
            _copy_archive_file(value, destination)
        else:
            raise TypeError("derive_many builders must return bytes, text, or a file path")

    def _cache_record(self, name: str, destination: Path, fingerprint: str,
                      dependency_state: list[dict[str, Any]],
                      params: Mapping[str, Any] | None, version: str, reused: bool,
                      rebuild_reasons: list[str]) -> dict[str, Any]:
        return {"role": "cache", "logical_name": name,
                "path": destination.relative_to(self._work).as_posix(),
                "size_bytes": destination.stat().st_size, "sha256": _sha256(destination),
                "fingerprint": fingerprint, "dependencies": dependency_state,
                "params": _jsonable(dict(params or {})), "version": version,
                "reused": reused, "rebuild_reasons": rebuild_reasons}

    def _register_cache_record(self, record: dict[str, Any]) -> None:
        with self._manifest_lock:
            self._manifest["artifacts"].append(record)
            self._manifest["reused" if record["reused"] else "rebuilt"].append(
                record["logical_name"])
            self._registered[record["logical_name"]] = record
            self._checkpoint([record["path"]])

    def _checkpoint(self, paths: Iterable[str] = ()) -> None:
        with self._manifest_lock:
            self._manifest["checkpointed_at"] = time.strftime(
                "%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            self._write_manifest()
            if self._s3:
                self._publish_checkpoint(paths)

    def _publish_checkpoint(self, paths: Iterable[str]) -> None:
        assert self._client is not None
        prefix = "/".join(part for part in (self._prefix, self.run_id) if part)
        relative_paths = {"manifest.json", *paths}
        for relative in relative_paths:
            file = self._work / _safe_name(relative)
            if not file.is_file():
                continue
            key = "/".join(part for part in (prefix, relative) if part)
            self._client.upload_file(str(file), self._bucket, key,
                                     ExtraArgs={"Metadata": {"sha256": _sha256(file)}})

    def _write_manifest(self) -> None:
        target = self._work / "manifest.json"
        temporary = target.with_suffix(".json.tmp")
        temporary.write_text(json.dumps(self._manifest, indent=2, sort_keys=True) + "\n",
                             encoding="utf-8")
        os.replace(temporary, target)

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

    With ``run-again: true`` in the params YAML, the latest checkpointed archive
    under that location is diffed and intact, fingerprint-matching derived
    artifacts are reused, including artifacts from an interrupted run.
    """
    return Run(script, archive, params, run_id, copy_source, s3_endpoint_url)
