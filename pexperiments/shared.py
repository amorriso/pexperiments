"""Immutable shared files for use by independent experiment runs."""
from __future__ import annotations

import json
import contextlib
import hashlib
import uuid
import threading
from datetime import datetime, timezone
import os
import re
import shutil
import tempfile
import time
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlparse

from filelock import FileLock, Timeout

from .run import _json_hash, _jsonable, _safe_name, _sha256


class SharedArtifactError(RuntimeError):
    """A shared artifact cannot safely be consumed or published."""


class SharedArtifactMissing(SharedArtifactError, FileNotFoundError):
    pass


class SharedArtifactIncompatible(SharedArtifactError):
    pass


class SharedArtifactIntegrityError(SharedArtifactError):
    pass


@dataclass(frozen=True)
class SharedArtifact:
    path: Path
    revision: str
    sha256: str
    metadata: Mapping[str, Any]


class SharedCache:
    """Store immutable named artifacts and register their use with a run."""

    def __init__(self, run, location, *, s3_endpoint_url=None):
        self.run = run
        parsed = urlparse(str(location))
        self.s3 = parsed.scheme == 's3'
        self.client = None
        if self.s3:
            if not parsed.netloc or parsed.username or parsed.password or parsed.query or parsed.fragment:
                raise ValueError('S3 location must be s3://bucket/prefix without credentials')
            try:
                import boto3
                from botocore.config import Config
            except ImportError as exc:
                raise RuntimeError('Install pexperiments[s3] to use S3') from exc
            self.bucket = parsed.netloc
            self.prefix = parsed.path.strip('/')
            self.location = f's3://{self.bucket}' + (f'/{self.prefix}' if self.prefix else '')
            self.client = boto3.client('s3', endpoint_url=s3_endpoint_url or run._endpoint,
                                       config=Config(s3={'addressing_style': 'path'}))
        else:
            if parsed.scheme:
                raise ValueError('Shared cache location must be a filesystem path or S3 URI')
            self.root = Path(location).expanduser().resolve()
            self.root.mkdir(parents=True, exist_ok=True)
            self.location = str(self.root)

    def _key(self, name, suffix):
        relative = _safe_name(name).as_posix()
        if relative in {'.', ''} or any(part in {'.', '..'} for part in relative.split('/')):
            raise ValueError(f'Invalid artifact name: {name!r}')
        if self.s3:
            return '/'.join(part for part in (self.prefix, relative, suffix) if part)
        target = self.root / relative / suffix
        if not target.resolve().is_relative_to(self.root):
            raise ValueError(f'Artifact path escapes cache root: {name!r}')
        return target

    def _get(self, key):
        if not self.s3:
            try:
                return key.read_bytes(), None
            except FileNotFoundError:
                return None, None
        try:
            obj = self.client.get_object(Bucket=self.bucket, Key=key)
            return obj['Body'].read(), obj['ETag']
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') in ('NoSuchKey', '404', 'NotFound'):
                return None, None
            raise

    def _put_immutable(self, key, data):
        if not self.s3:
            key.parent.mkdir(parents=True, exist_ok=True)
            temporary = key.parent / f".{key.name}.{uuid.uuid4().hex}.tmp"
            try:
                with temporary.open('xb') as stream:
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
                try:
                    os.link(temporary, key)
                except FileExistsError:
                    if key.read_bytes() != data:
                        raise SharedArtifactIntegrityError(f'Immutable artifact differs: {key}')
            finally:
                temporary.unlink(missing_ok=True)
            return
        try:
            self.client.put_object(Bucket=self.bucket, Key=key, Body=data, IfNoneMatch='*')
        except Exception as exc:
            if getattr(exc, 'response', {}).get('ResponseMetadata', {}).get('HTTPStatusCode') not in (409, 412):
                raise
            existing, _ = self._get(key)
            if existing != data:
                raise SharedArtifactIntegrityError(f'Immutable artifact differs: {key}') from exc

    def _put_file_immutable(self, key, source):
        if not self.s3:
            key.parent.mkdir(parents=True, exist_ok=True)
            temporary = key.parent / f".{key.name}.{uuid.uuid4().hex}.tmp"
            try:
                with source.open('rb') as inp, temporary.open('xb') as out:
                    shutil.copyfileobj(inp, out, length=1024 * 1024)
                    out.flush()
                    os.fsync(out.fileno())
                try:
                    os.link(temporary, key)
                except FileExistsError:
                    if key.stat().st_size != source.stat().st_size or _sha256(key) != _sha256(source):
                        raise SharedArtifactIntegrityError(f'Immutable artifact differs: {key}')
            finally:
                temporary.unlink(missing_ok=True)
            return
        try:
            with source.open('rb') as body:
                self.client.put_object(Bucket=self.bucket, Key=key, Body=body, IfNoneMatch='*')
        except Exception as exc:
            if getattr(exc, 'response', {}).get('ResponseMetadata', {}).get('HTTPStatusCode') not in (409, 412):
                raise
            with tempfile.TemporaryFile() as existing:
                response = self.client.get_object(Bucket=self.bucket, Key=key)
                with response['Body'] as body:
                    shutil.copyfileobj(body, existing, length=1024 * 1024)
                existing.seek(0)
                digest = hashlib.sha256()
                for chunk in iter(lambda: existing.read(1024 * 1024), b''):
                    digest.update(chunk)
                if existing.tell() != source.stat().st_size or digest.hexdigest() != _sha256(source):
                    raise SharedArtifactIntegrityError(f'Immutable artifact differs: {key}') from exc

    def _read_manifest(self, name, revision, schema, params):
        if not isinstance(revision, str) or not re.fullmatch(r'[0-9a-f]{64}', revision):
            raise SharedArtifactIntegrityError(f'{name}: invalid revision')
        raw, _ = self._get(self._key(name, f'revisions/{revision}/manifest.json'))
        if raw is None:
            raise SharedArtifactMissing(f'{name}: missing revision {revision}')
        try:
            metadata = json.loads(raw)
            identity = {k: metadata[k] for k in ('format', 'name', 'schema', 'params', 'producer', 'dependencies', 'sha256', 'size_bytes')}
            if 'repair_nonce' in metadata:
                identity['repair_nonce'] = metadata['repair_nonce']
        except (ValueError, KeyError, TypeError) as exc:
            raise SharedArtifactIntegrityError(f'{name}: invalid manifest for {revision}') from exc
        if (identity['format'] != 'pexperiments-shared-v1' or _json_hash(identity) != revision
                or metadata.get('revision') != revision):
            raise SharedArtifactIntegrityError(f'{name}: invalid revision manifest {revision}')
        if metadata['name'] != name or metadata['schema'] != schema or metadata['params'] != _jsonable(dict(params or {})):
            raise SharedArtifactIncompatible(f'{name}: schema or parameters differ for {revision}')
        return metadata

    def _read_revision(self, name, revision, schema, params, *, register=True):
        metadata = self._read_manifest(name, revision, schema, params)
        key = self._key(name, f'revisions/{revision}/payload')
        if not self.s3:
            if not key.is_file() or key.stat().st_size != metadata['size_bytes'] or _sha256(key) != metadata['sha256']:
                raise SharedArtifactIntegrityError(f'{name}: missing or corrupt payload for {revision}')
            artifact = SharedArtifact(key, revision, metadata['sha256'], metadata)
            if register:
                self._register(artifact)
            return artifact
        target = self.run._scratch / 'shared' / revision / 'payload'
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(f".{uuid.uuid4().hex}.tmp")
        try:
            try:
                source = (self.client.get_object(Bucket=self.bucket, Key=key)['Body']
                          if self.s3 else key.open('rb'))
                with source, temporary.open('wb') as output:
                    shutil.copyfileobj(source, output, length=1024 * 1024)
            except Exception as exc:
                if isinstance(exc, FileNotFoundError) or getattr(exc, 'response', {}).get('Error', {}).get('Code') in ('NoSuchKey', '404', 'NotFound'):
                    raise SharedArtifactIntegrityError(f'{name}: missing payload for {revision}') from exc
                raise
            if temporary.stat().st_size != metadata['size_bytes'] or _sha256(temporary) != metadata['sha256']:
                raise SharedArtifactIntegrityError(f'{name}: checksum mismatch for {revision}')
            os.replace(temporary, target)
        finally:
            temporary.unlink(missing_ok=True)
        artifact = SharedArtifact(target, revision, metadata['sha256'], metadata)
        if register:
            self._register(artifact)
        return artifact

    def _register(self, artifact):
        metadata = artifact.metadata
        reference = {'location': self.location, 'name': metadata['name'], 'revision': artifact.revision,
                     'schema': metadata['schema'], 'sha256': artifact.sha256}
        with self.run._manifest_lock:
            self.run._shared_paths[str(artifact.path.resolve())] = reference
            entries = self.run._manifest.setdefault('shared_artifacts', [])
            if reference not in entries:
                entries.append(reference)
                self.run._checkpoint()

    def require(self, *, name, schema, params=None, revision=None):
        name = _safe_name(name).as_posix()
        if revision is not None:
            return self._read_revision(name, revision, schema, params)
        deadline = time.monotonic() + 60
        while True:
            raw, _ = self._get(self._key(name, 'current.json'))
            if raw is not None:
                try:
                    pointer = json.loads(raw)
                    revision = pointer.get('revision')
                    lease = pointer.get('lease')
                except (ValueError, AttributeError, TypeError) as exc:
                    raise SharedArtifactIntegrityError(f'{name}: invalid current pointer') from exc
                if revision:
                    return self._read_revision(name, revision, schema, params)
                if not lease or lease.get('expires', 0) <= time.time():
                    raise SharedArtifactMissing(f'{name}: no current revision')
            elif not self.s3:
                # Wait for a local builder that may already hold the lock.
                with self._lock(name):
                    raw, _ = self._get(self._key(name, 'current.json'))
                if raw is not None:
                    continue
                raise SharedArtifactMissing(f'{name}: no current revision')
            else:
                raise SharedArtifactMissing(f'{name}: no current revision')
            if time.monotonic() >= deadline:
                raise TimeoutError(f'{name}: timed out waiting for shared artifact')
            time.sleep(.1)

    def derive(self, *, name, schema, producer, build, params=None, dependencies=None, refresh=False, repair=False):
        """Build missing artifacts and explicitly refresh stale artifacts."""
        name = _safe_name(name).as_posix()
        params = _jsonable(dict(params or {}))
        dependencies = _jsonable(dict(dependencies or {}))
        if not schema or not producer:
            raise ValueError("schema and producer are required")
        with self._lock(name) as lease:
            pointer_key = self._key(name, "current.json")
            if self.s3:
                raw = lease.previous
            else:
                raw, _ = self._get(pointer_key)
            if raw is not None:
                try:
                    revision = json.loads(raw)["revision"]
                except (ValueError, KeyError, TypeError) as exc:
                    raise SharedArtifactIntegrityError(f"{name}: invalid current pointer") from exc
                if revision:
                    try:
                        current = self._read_revision(name, revision, schema, params, register=False)
                    except SharedArtifactIntegrityError:
                        if not repair:
                            raise
                        # Repair is an explicit new revision, never an overwrite.
                        self._read_manifest(name, revision, schema, params)
                    else:
                        if current.metadata["producer"] == producer and current.metadata["dependencies"] == dependencies and not refresh:
                            self._register(current)
                            return current
                        if not refresh:
                            raise SharedArtifactIncompatible(f"{name}: producer or dependencies changed; explicit refresh required")
            with tempfile.TemporaryDirectory(prefix="pexperiments-shared-") as temp:
                path = Path(temp) / "payload"
                build(path)
                if not path.is_file() or path.is_symlink():
                    raise RuntimeError(f"Builder for {name!r} did not create a regular file")
                digest = _sha256(path)
                identity = {"format": "pexperiments-shared-v1", "name": name,
                            "schema": schema, "params": params, "producer": producer,
                            "dependencies": dependencies, "sha256": digest, "size_bytes": path.stat().st_size}
                if repair:
                    identity["repair_nonce"] = uuid.uuid4().hex
                revision = _json_hash(identity)
                manifest_key = self._key(name, f"revisions/{revision}/manifest.json")
                existing_manifest, _ = self._get(manifest_key)
                if existing_manifest is None:
                    metadata = {**identity, "revision": revision,
                                "created_at": datetime.now(timezone.utc).isoformat()}
                    manifest = json.dumps(metadata, sort_keys=True, separators=(",", ":")).encode()
                else:
                    manifest = existing_manifest
                self._put_file_immutable(self._key(name, f"revisions/{revision}/payload"), path)
                try:
                    self._put_immutable(manifest_key, manifest)
                except SharedArtifactIntegrityError:
                    # A prior publisher may have committed the same revision
                    # with a different creation timestamp. Verify it fully.
                    existing, _ = self._get(manifest_key)
                    try:
                        recorded = json.loads(existing)
                        equivalent = all(recorded.get(key) == value for key, value in identity.items())
                        equivalent = equivalent and recorded.get("revision") == revision
                    except (TypeError, ValueError):
                        equivalent = False
                    if not equivalent:
                        raise
                self._read_revision(name, revision, schema, params, register=False)
                pointer = json.dumps({"revision": revision}, sort_keys=True).encode()
                if self.s3:
                    lease.publish(revision)
                else:
                    pointer_key.parent.mkdir(parents=True, exist_ok=True)
                    temporary = pointer_key.with_name(f".current-{uuid.uuid4().hex}.tmp")
                    try:
                        temporary.write_bytes(pointer)
                        os.replace(temporary, pointer_key)
                    finally:
                        temporary.unlink(missing_ok=True)
                return self._read_revision(name, revision, schema, params)

    def derive_many(self, items, *, contract, build, max_workers=1):
        """Resolve independent artifacts with bounded concurrent builders.

        ``contract(item)`` returns keyword arguments accepted by ``derive``
        except ``build``. The builder receives the item and destination path.
        """
        if max_workers < 1:
            raise ValueError("max_workers must be positive")
        items = list(items)
        contracts = [(item, dict(contract(item))) for item in items]
        if len({entry[1]['name'] for entry in contracts}) != len(contracts):
            raise ValueError("shared artifact names must be unique")
        results = {}
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {executor.submit(self.derive, **spec,
                                       build=lambda path, item=item: build(item, path)): item
                       for item, spec in contracts}
            for future in as_completed(futures):
                results[futures[future]] = future.result()
        return results

    @contextlib.contextmanager
    def _lock(self, name):
        if self.s3:
            lease = _S3Lease(self, name)
            lease.acquire()
            try:
                yield lease
            finally:
                lease.close()
            return
        lockfile = self._key(name, ".lock")
        lockfile.parent.mkdir(parents=True, exist_ok=True)
        lock = FileLock(str(lockfile), timeout=60)
        try:
            with lock:
                yield
        except Timeout as exc:
            raise TimeoutError(f"{name}: timed out waiting for shared artifact") from exc



class _S3Lease:
    """A renewable lease embedded in the conditionally updated current pointer."""

    def __init__(self, cache, name):
        self.cache, self.name = cache, name
        self.key = cache._key(name, 'current.json')
        self.owner = uuid.uuid4().hex
        self.etag = None
        self.previous = None
        self.revision = None
        self.stop = threading.Event()
        self.mutex = threading.Lock()
        self.lost = False
        self.published = False

    def _put(self, value, etag):
        args = {'IfMatch': etag} if etag else {'IfNoneMatch': '*'}
        result = self.cache.client.put_object(Bucket=self.cache.bucket, Key=self.key,
                                             Body=json.dumps(value, sort_keys=True).encode(), **args)
        return result['ETag']

    @staticmethod
    def _conflict(exc):
        return getattr(exc, 'response', {}).get('ResponseMetadata', {}).get('HTTPStatusCode') in (409, 412)

    def acquire(self):
        deadline = time.monotonic() + 60
        while True:
            raw, etag = self.cache._get(self.key)
            try:
                pointer = json.loads(raw) if raw else {}
                lease = pointer.get('lease')
                revision = pointer.get('revision')
            except (ValueError, AttributeError) as exc:
                raise SharedArtifactIntegrityError(f'{self.name}: invalid current pointer') from exc
            if not lease or lease.get('expires', 0) <= time.time():
                value = {'revision': revision, 'lease': {'owner': self.owner, 'expires': time.time() + 30}}
                try:
                    self.etag = self._put(value, etag)
                except Exception as exc:
                    if not self._conflict(exc):
                        raise
                else:
                    self.previous = json.dumps({'revision': revision}).encode() if revision else None
                    self.revision = revision
                    self.thread = threading.Thread(target=self._renew, daemon=True)
                    self.thread.start()
                    return
            if time.monotonic() >= deadline:
                raise TimeoutError(f'{self.name}: timed out waiting for shared artifact')
            time.sleep(.1)

    def _renew(self):
        while not self.stop.wait(10):
            with self.mutex:
                try:
                    self.etag = self._put({'revision': self.revision, 'lease': {
                        'owner': self.owner, 'expires': time.time() + 30}}, self.etag)
                except Exception:
                    self.lost = True
                    return

    def publish(self, revision):
        with self.mutex:
            if self.lost:
                raise SharedArtifactError(f'{self.name}: lost publication lease')
            try:
                self.etag = self._put({'revision': revision}, self.etag)
            except Exception as exc:
                raise SharedArtifactError(f'{self.name}: lost publication lease') from exc
            self.published = True

    def close(self):
        self.stop.set()
        self.thread.join()
        if self.published or self.lost:
            return
        with self.mutex:
            try:
                self._put({'revision': self.revision}, self.etag)
            except Exception as exc:
                if not self._conflict(exc):
                    raise
