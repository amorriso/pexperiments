import tempfile
import unittest
from pathlib import Path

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


if __name__ == "__main__":
    unittest.main()
