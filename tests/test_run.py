import errno
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

from pexperiments.run import Run


class DeriveManyTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.script = self.root / "experiment.py"
        self.script.write_text("# stable experiment\n", encoding="utf-8")
        self.params = self.root / "experiment.params.yaml"
        self.params.write_text(yaml.safe_dump({
            "archive": str(self.root / "runs"), "run-again": True,
            "scale": 2,
        }), encoding="utf-8")
        self.archive = self.root / "runs"

    def tearDown(self):
        self.temporary.cleanup()

    def _derive(self, run, items, builder, scale=2):
        watermark = run.write_json("source-watermarks.json", {"last-id": 10})
        return run.derive_many(
            items, name=lambda item: f"item-{item}",
            output=lambda item: f"items/{item}.txt", build=builder,
            params=lambda item: {"item": item, "scale": scale},
            depends_on=[watermark], max_workers=2,
        )

    def test_restricted_metadata_preserves_archives_and_cache_reuse(self):
        source = self.root / "sample.bin"
        source.write_bytes(b"sample\x00data")
        built = []
        with patch("shutil.copystat", side_effect=PermissionError(errno.EPERM, "denied")):
            for attempt in range(2):
                with Run(self.script, params=self.params) as run:
                    archived = run.input(source)
                    result = run.derive("single", "single.bin",
                                        lambda path: path.write_bytes(archived.read_bytes()),
                                        depends_on=[archived])
                    batch = self._derive(run, [1], lambda item: built.append(item) or source)
                    output = run.output(result)
                    self.assertEqual((run.path / "source/script.py").read_bytes(), self.script.read_bytes())
                    self.assertEqual((run.path / "source/params.yaml").read_bytes(), self.params.read_bytes())
                    for path in (archived, batch[1], output):
                        self.assertEqual(path.read_bytes(), source.read_bytes())
                    if attempt:
                        self.assertTrue({"single", "item-1"}.issubset(run.reused_steps))
        self.assertEqual(built, [1])

    def test_unsupported_metadata_is_optional(self):
        with patch("shutil.copystat", side_effect=OSError(errno.ENOTSUP, "unsupported")):
            with Run(self.script, params=self.params) as run:
                self.assertEqual((run.path / "source/script.py").read_bytes(), self.script.read_bytes())

    def test_data_permission_errors_and_metadata_io_errors_propagate(self):
        for operation, code in [("copyfile", errno.EACCES), ("copystat", errno.EIO)]:
            with self.subTest(operation=operation), Run(self.script, params=self.params) as run:
                with patch("shutil." + operation, side_effect=OSError(code, "failure")):
                    with self.assertRaises(OSError) as caught:
                        run.output(self.script)
                self.assertEqual(caught.exception.errno, code)

    def test_interrupted_run_checkpoints_and_reuses_completed_items(self):
        first = Run(self.script, params=self.params)
        built_first = []
        artifacts = self._derive(first, [1, 2],
                                 lambda item: built_first.append(item) or str(item * 2))
        self.assertEqual(set(artifacts), {1, 2})
        manifest = yaml.safe_load((first.path / "manifest.json").read_text())
        self.assertEqual(manifest["status"], "RUNNING")
        self.assertEqual({item["logical_name"] for item in manifest["artifacts"]
                          if item["role"] == "cache"}, {"item-1", "item-2"})

        # Deliberately do not exit the first context. This models a process that
        # was terminated after its artifacts and manifest were checkpointed.
        second = Run(self.script, params=self.params)
        built_second = []
        resumed = self._derive(second, [1, 2],
                               lambda item: built_second.append(item) or "incorrect")
        self.assertEqual(built_second, [])
        self.assertEqual([resumed[item].read_text() for item in [1, 2]], ["2", "4"])
        self.assertEqual(set(second.reused_steps), {"item-1", "item-2"})
        second.__exit__(None, None, None)

    def test_changed_item_parameters_only_rebuild_that_item(self):
        with Run(self.script, params=self.params) as first:
            self._derive(first, [1, 2], lambda item: str(item * 2))

        second = Run(self.script, params=self.params)
        built = []
        watermark = second.write_json("source-watermarks.json", {"last-id": 10})
        second.derive_many(
            [1, 2], name=lambda item: f"item-{item}",
            output=lambda item: f"items/{item}.txt",
            build=lambda item: built.append(item) or str(item * 3),
            params=lambda item: {"item": item, "scale": 3 if item == 2 else 2},
            depends_on=[watermark], max_workers=2,
        )
        self.assertEqual(built, [2])
        self.assertEqual(second.reused_steps, ["item-1"])
        self.assertEqual(second.rebuilt_steps, ["item-2"])
        second.__exit__(None, None, None)

    def test_forced_rebuild_is_reused_by_the_next_normal_run(self):
        with Run(self.script, params=self.params) as first:
            self._derive(first, [1, 2], lambda item: str(item * 2))

        forced = Run(self.script, params=self.params)
        rebuilt = []
        watermark = forced.write_json("source-watermarks.json", {"last-id": 10})
        forced.derive_many(
            [1, 2], name=lambda item: f"item-{item}",
            output=lambda item: f"items/{item}.txt",
            build=lambda item: rebuilt.append(item) or str(item * 10),
            params=lambda item: {"item": item, "scale": 2},
            depends_on=[watermark], max_workers=2, force=True,
        )
        self.assertEqual(rebuilt, [1, 2])
        self.assertEqual(set(forced.rebuilt_steps), {"item-1", "item-2"})
        forced.__exit__(None, None, None)

        resumed = Run(self.script, params=self.params)
        untouched = []
        artifacts = self._derive(resumed, [1, 2],
                                 lambda item: untouched.append(item) or "wrong")
        self.assertEqual(untouched, [])
        self.assertEqual([artifacts[item].read_text() for item in (1, 2)], ["10", "20"])
        self.assertEqual(set(resumed.reused_steps), {"item-1", "item-2"})
        resumed.__exit__(None, None, None)

    def test_single_artifact_force_preserves_fingerprint(self):
        with Run(self.script, params=self.params) as first:
            first.derive("value", "value.txt", lambda path: path.write_text("first"))

        forced = Run(self.script, params=self.params)
        forced.derive("value", "value.txt", lambda path: path.write_text("second"), force=True)
        self.assertEqual(forced.rebuilt_steps, ["value"])
        forced.__exit__(None, None, None)

        resumed = Run(self.script, params=self.params)
        path = resumed.derive("value", "value.txt", lambda target: target.write_text("wrong"))
        self.assertEqual(path.read_text(), "second")
        self.assertEqual(resumed.reused_steps, ["value"])
        resumed.__exit__(None, None, None)

    def test_manifest_explains_rebuild_and_reuse(self):
        with Run(self.script, params=self.params) as first:
            first.derive("value", "value.txt", lambda path: path.write_text("first"),
                         params={"scale": 2}, version="1")
        self.assertEqual(first._manifest["artifacts"][-1]["rebuild_reasons"], ["new_artifact"])

        second = Run(self.script, params=self.params)
        second.derive("value", "value.txt", lambda path: path.write_text("wrong"),
                      params={"scale": 3}, version="1")
        self.assertEqual(second._manifest["artifacts"][-1]["rebuild_reasons"],
                         ["parameters_changed"])
        second.__exit__(None, None, None)

        forced = Run(self.script, params=self.params)
        forced.derive("value", "value.txt", lambda path: path.write_text("forced"),
                      params={"scale": 3}, version="1", force=True)
        self.assertEqual(forced._manifest["artifacts"][-1]["rebuild_reasons"], ["forced"])
        forced.__exit__(None, None, None)

        resumed = Run(self.script, params=self.params)
        resumed.derive("value", "value.txt", lambda path: path.write_text("wrong"),
                       params={"scale": 3}, version="1")
        self.assertEqual(resumed._manifest["artifacts"][-1]["rebuild_reasons"], [])
        resumed.__exit__(None, None, None)

    def test_derive_many_records_rebuild_reason(self):
        with Run(self.script, params=self.params) as first:
            self._derive(first, [1], lambda item: str(item))
        second = Run(self.script, params=self.params)
        self._derive(second, [1], lambda item: str(item), scale=4)
        item = next(record for record in second._manifest["artifacts"]
                    if record.get("logical_name") == "item-1")
        self.assertEqual(item["rebuild_reasons"], ["parameters_changed"])
        second.__exit__(None, None, None)


if __name__ == "__main__":
    unittest.main()

class PreviousRunOrderingTests(unittest.TestCase):
    def test_latest_run_wins_when_all_start_in_same_second(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = root / 'experiment.py'
            script.write_text('# stable\n')
            params = root / 'params.yaml'
            params.write_text(yaml.safe_dump({'archive': str(root/'runs'), 'run-again': True}))
            first_ns = 1800000000100000000
            previous_id = None
            for index in range(4):
                with patch('pexperiments.run.time.time_ns', return_value=first_ns + index * 1000):
                    with Run(script, params=params) as run:
                        self.assertEqual(run.changes['previous_run_id'], previous_id)
                        run.derive('value', 'value', lambda path: path.write_text('cached'))
                        if index:
                            self.assertEqual(run.reused_steps, ['value'])
                        previous_id = run.run_id
