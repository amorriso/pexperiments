import json
import tempfile
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import yaml
from pexperiments.run import Run
from pexperiments.shared import SharedArtifactIncompatible, SharedArtifactIntegrityError, SharedArtifactMissing

class SharedCacheTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.script = self.root / 'experiment.py'
        self.script.write_text('# first\n')
        self.params = self.root / 'params.yaml'
        self.params.write_text(yaml.safe_dump({'archive': str(self.root / 'runs')}))
        self.shared = self.root / 'shared'

    def tearDown(self):
        self.tmp.cleanup()

    def run_context(self):
        return Run(self.script, params=self.params)

    def test_independent_scripts_share_and_pin_revision(self):
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            first = cache.derive(name='data/1', schema='test/1', producer='builder/1',
                                 params={'id': 1}, dependencies={'source': 'a'},
                                 build=lambda p: p.write_text('first'))
        self.script.write_text('# different experiment\n')
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            cached = cache.derive(name='data/1', schema='test/1', producer='builder/1',
                                  params={'id': 1}, dependencies={'source': 'a'},
                                  build=lambda p: self.fail('cache hit called builder'))
            self.assertEqual(cached.path.read_text(), 'first')
            second = cache.derive(name='data/1', schema='test/1', producer='builder/1',
                                  params={'id': 1}, dependencies={'source': 'b'},
                                  refresh=True, build=lambda p: p.write_text('second'))
            self.assertNotEqual(first.revision, second.revision)
            self.assertEqual(cache.require(name='data/1', schema='test/1', params={'id': 1},
                                           revision=first.revision).path.read_text(), 'first')
            manifest = json.loads((run.path / 'manifest.json').read_text())
            self.assertEqual({x['revision'] for x in manifest['shared_artifacts']},
                             {first.revision, second.revision})

    def test_missing_mismatch_and_corruption_fail(self):
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            with self.assertRaises(SharedArtifactMissing):
                cache.require(name='x', schema='v1')
            result = cache.derive(name='x', schema='v1', producer='v1', build=lambda p: p.write_text('data'))
            with self.assertRaises(SharedArtifactIncompatible):
                cache.require(name='x', schema='v2')
            with self.assertRaises(SharedArtifactIncompatible):
                cache.derive(name='x', schema='v1', producer='v2', build=lambda p: None)
            (self.shared / 'x' / 'revisions' / result.revision / 'payload').write_text('damaged')
            with self.assertRaises(SharedArtifactIntegrityError):
                cache.require(name='x', schema='v1')

    def test_explicit_repair_creates_new_revision(self):
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            first = cache.derive(name='repair', schema='v1', producer='v1',
                                 build=lambda path: path.write_text('original'))
            key = cache._key('repair', f'revisions/{first.revision}/payload')
            if cache.s3:
                cache.client.put_object(Bucket=cache.bucket, Key=key, Body=b'damaged')
            else:
                key.write_text('damaged')
            with self.assertRaises(SharedArtifactIntegrityError):
                cache.derive(name='repair', schema='v1', producer='v1',
                             build=lambda path: path.write_text('original'))
            fixed = cache.derive(name='repair', schema='v1', producer='v1', repair=True,
                                 build=lambda path: path.write_text('original'))
            self.assertNotEqual(first.revision, fixed.revision)
            self.assertEqual(fixed.path.read_text(), 'original')
            with self.assertRaises(SharedArtifactIntegrityError):
                cache.require(name='repair', schema='v1', revision=first.revision)

    def test_shared_dependency_is_pinned_and_modification_rejected(self):
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            artifact = cache.derive(name='data', schema='v1', producer='v1',
                                    build=lambda path: path.write_text('value'))
            derived = run.derive('output', 'output.txt', lambda path: path.write_text('result'),
                                 depends_on=[artifact.path])
            manifest = json.loads((run.path / 'manifest.json').read_text())
            record = next(x for x in manifest['artifacts'] if x.get('logical_name') == 'output')
            self.assertEqual(record['dependencies'][0]['revision'], artifact.revision)
            artifact.path.write_text('modified')
            with self.assertRaises(ValueError):
                run.derive('second', 'second.txt', lambda path: path.write_text('x'),
                           depends_on=[artifact.path])

    def test_failed_builder_does_not_publish(self):
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            def fail(path):
                path.write_text('partial')
                raise RuntimeError('interrupted')
            with self.assertRaises(RuntimeError):
                cache.derive(name='failed', schema='v1', producer='v1', build=fail)
            with self.assertRaises(SharedArtifactMissing):
                cache.require(name='failed', schema='v1')
            result = cache.derive(name='failed', schema='v1', producer='v1',
                                  build=lambda path: path.write_text('complete'))
            self.assertEqual(result.path.read_text(), 'complete')

    def test_shared_payload_is_not_copied_into_run_archive(self):
        with self.run_context() as run:
            artifact = run.shared_cache(self.shared).derive(
                name='large', schema='v1', producer='v1',
                build=lambda path: path.write_text('payload'))
            run_path, local_path = run.path, artifact.path
            self.assertFalse(local_path.is_relative_to(run_path))
            self.assertEqual(local_path.read_text(), 'payload')
        self.assertFalse((run_path / '.shared').exists())
        if isinstance(self.shared, str):
            self.assertFalse(local_path.exists())
        else:
            self.assertTrue(local_path.exists())

    def test_batch_reuses_without_invoking_builders(self):
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            def contract(item):
                return {'name': f'batch/{item}', 'schema': 'v1', 'producer': 'v1'}
            first = cache.derive_many([1, 2, 3], contract=contract,
                                      build=lambda item, path: path.write_text(str(item)), max_workers=2)
            self.assertEqual({k: v.path.read_text() for k, v in first.items()}, {1: '1', 2: '2', 3: '3'})
            second = cache.derive_many([1, 2, 3], contract=contract,
                                       build=lambda item, path: self.fail('unexpected build'), max_workers=2)
            self.assertEqual({k: v.revision for k, v in first.items()},
                             {k: v.revision for k, v in second.items()})

    def test_concurrent_local_build_is_single(self):
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            calls = []
            def build(path):
                import time
                calls.append(1)
                time.sleep(.1)
                path.write_text('value')
            def derive(_):
                return cache.derive(name='concurrent', schema='v1', producer='v1', build=build)
            with ThreadPoolExecutor(max_workers=4) as pool:
                results = list(pool.map(derive, range(4)))
            self.assertEqual(len(calls), 1)
            self.assertEqual(len({item.revision for item in results}), 1)

    def test_expired_filesystem_lease_fences_old_writer(self):
        if isinstance(self.shared, str):
            self.skipTest('filesystem lease test')
        import os
        import time
        from pexperiments.shared import _FilesystemLease, SharedArtifactError
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            old = _FilesystemLease(cache, 'stale')
            old.acquire()
            old.stop.set()
            old.thread.join()
            past = time.time() - 300
            os.utime(old.token, (past, past))
            new = _FilesystemLease(cache, 'stale')
            new.acquire()
            try:
                with self.assertRaises(SharedArtifactError):
                    old.publish('a' * 64)
                new.publish('b' * 64)
                raw, generation = cache._pointer('stale')
                self.assertEqual(json.loads(raw)['revision'], 'b' * 64)
                self.assertEqual(generation, 1)
            finally:
                old.close()
                new.close()

    def test_abandoned_empty_filesystem_lease_is_recovered(self):
        if isinstance(self.shared, str):
            self.skipTest('filesystem lease test')
        import os
        import time
        from pexperiments.shared import _FilesystemLease
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            directory = cache._key('empty', '.lease')
            directory.mkdir(parents=True)
            past = time.time() - 300
            os.utime(directory, (past, past))
            lease = _FilesystemLease(cache, 'empty')
            lease.acquire()
            lease.close()
            self.assertFalse(directory.exists())

    def test_stale_generation_cannot_replace_a_newer_commit(self):
        if isinstance(self.shared, str):
            self.skipTest('filesystem lease test')
        from pexperiments.shared import _FilesystemLease, SharedArtifactError
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            first = cache.derive(name='fenced', schema='v1', producer='v1',
                                 build=lambda p: p.write_text('committed'))
            lease = _FilesystemLease(cache, 'fenced')
            lease.acquire()
            try:
                lease.generation = 0  # Simulate a writer that observed an older pointer.
                with self.assertRaises(SharedArtifactError):
                    lease.publish('a' * 64)
            finally:
                lease.close()
            self.assertEqual(cache.require(name='fenced', schema='v1').revision, first.revision)

    def test_legacy_current_pointer_can_be_read_and_refreshed(self):
        if isinstance(self.shared, str):
            self.skipTest('filesystem lease test')
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            first = cache.derive(name='legacy', schema='v1', producer='v1',
                                 build=lambda p: p.write_text('old'))
            old_pointer = self.shared / 'legacy' / 'commits' / '00000000000000000001.json'
            old_pointer.replace(self.shared / 'legacy' / 'current.json')
            self.assertEqual(cache.require(name='legacy', schema='v1').revision, first.revision)
            second = cache.derive(name='legacy', schema='v1', producer='v1', refresh=True,
                                  build=lambda p: p.write_text('new'))
            self.assertEqual(cache.require(name='legacy', schema='v1').revision, second.revision)
            self.assertEqual(cache.require(name='legacy', schema='v1', revision=first.revision).path.read_text(), 'old')

class S3SharedCacheTests(SharedCacheTests):
    def setUp(self):
        import os
        from unittest.mock import patch
        from moto import mock_aws
        self.env = patch.dict(os.environ, {'AWS_ACCESS_KEY_ID': 'testing',
                    'AWS_SECRET_ACCESS_KEY': 'testing', 'AWS_DEFAULT_REGION': 'us-east-1'})
        self.env.start()
        self.mock = mock_aws()
        self.mock.start()
        # Moto checks preconditions and writes separately. Serialize its
        # handler so conditional puts model S3's atomic operation.
        import threading
        from moto.s3.responses import S3Response
        mutex = threading.Lock()
        put_object = S3Response.put_object
        def atomic_put(response):
            with mutex:
                return put_object(response)
        self.atomic_patch = patch.object(S3Response, 'put_object', atomic_put)
        self.atomic_patch.start()
        super().setUp()
        import boto3
        boto3.client('s3').create_bucket(Bucket='shared-bucket')
        self.shared = 's3://shared-bucket/prefix'

    def tearDown(self):
        super().tearDown()
        self.atomic_patch.stop()
        self.mock.stop()
        self.env.stop()

    def test_missing_mismatch_and_corruption_fail(self):
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            with self.assertRaises(SharedArtifactMissing):
                cache.require(name='x', schema='v1')

            result = cache.derive(name='x', schema='v1', producer='v1', build=lambda p: p.write_text('data'))
            with self.assertRaises(SharedArtifactIncompatible):
                cache.require(name='x', schema='v2')
            cache.client.put_object(Bucket=cache.bucket,
                Key=cache._key('x', f'revisions/{result.revision}/payload'), Body=b'damaged')
            with self.assertRaises(SharedArtifactIntegrityError):
                cache.require(name='x', schema='v1')

    def test_s3_run_archive_does_not_upload_shared_payload(self):
        import boto3
        with Run(self.script, archive='s3://shared-bucket/runs', params=self.params) as run:
            artifact = run.shared_cache(self.shared).derive(
                name='remote', schema='v1', producer='v1',
                build=lambda path: path.write_text('payload'))
            scratch_path = artifact.path
            run_id = run.run_id
            self.assertEqual(scratch_path.read_text(), 'payload')
        self.assertFalse(scratch_path.exists())
        objects = boto3.client('s3').list_objects_v2(
            Bucket='shared-bucket', Prefix=f'runs/{run_id}/').get('Contents', [])
        self.assertTrue(objects)
        self.assertFalse(any('/shared/' in item['Key'] or '/payload' in item['Key'] for item in objects))

    def test_lost_lease_cannot_publish(self):
        import time
        from pexperiments.shared import _S3Lease, SharedArtifactError
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            first = _S3Lease(cache, 'lease')
            first.acquire()
            cache.client.put_object(Bucket=cache.bucket, Key=first.key,
                                    Body=json.dumps({'revision': None, 'lease': {
                                        'owner': 'dead', 'expires': time.time()-1}}).encode())
            second = _S3Lease(cache, 'lease')
            second.acquire()
            try:
                with self.assertRaises(SharedArtifactError):
                    first.publish('a' * 64)
                second.publish('b' * 64)
            finally:
                first.close()
                second.close()
            raw, _ = cache._get(first.key)
            self.assertEqual(json.loads(raw)['revision'], 'b' * 64)

    def test_expired_lease_recovery_and_failed_refresh(self):
        import time
        with self.run_context() as run:
            cache = run.shared_cache(self.shared)
            cache.client.put_object(Bucket=cache.bucket, Key=cache._key('abandoned', 'current.json'),
                                   Body=json.dumps({'revision': None, 'lease': {'owner': 'dead',
                                                                               'expires': time.time()-1}}).encode())
            result = cache.derive(name='abandoned', schema='v1', producer='v1',
                                  build=lambda p: p.write_text('ok'))
            def fail(path):
                raise RuntimeError('failure')
            with self.assertRaises(RuntimeError):
                cache.derive(name='abandoned', schema='v1', producer='v2', refresh=True, build=fail)
            self.assertEqual(cache.require(name='abandoned', schema='v1').revision, result.revision)
