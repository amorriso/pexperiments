"""Installed command-line demonstration for experiment-archive."""

from __future__ import annotations

import argparse
import tempfile
from pathlib import Path

import yaml

import experiments


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the synthetic experiment-archive demo")
    parser.add_argument("--archive", help="Local archive directory or s3://bucket/prefix")
    parser.add_argument("--scale", type=float, help="Override the example's scale parameter")
    parser.add_argument("--minimum-adjusted-value", type=float,
                        help="Override the summary threshold to demonstrate selective reruns")
    args = parser.parse_args()

    package_dir = Path(__file__).resolve().parent
    params = yaml.safe_load((package_dir / "demo.params.yaml").read_text(encoding="utf-8"))
    if args.archive is not None:
        params["archive"] = args.archive
    if args.scale is not None:
        params["scale"] = args.scale
    if args.minimum_adjusted_value is not None:
        params["minimum-adjusted-value"] = args.minimum_adjusted_value

    with tempfile.TemporaryDirectory(prefix="experiment-archive-demo-") as temp_dir:
        params_file = Path(temp_dir) / "demo.params.yaml"
        params_file.write_text(yaml.safe_dump(params, sort_keys=False), encoding="utf-8")

        with experiments.start(__file__, params=params_file) as run:
            source = run.input(package_dir / "demo_measurements.csv", name="measurements.csv")
            assert source is not None
            scale = run.params_data["scale"]

            def prepare(destination: Path) -> None:
                frame = experiments.read_table(source)
                frame["adjusted"] = frame["measurement"] * scale
                experiments.write_table(frame, destination)

            prepared = run.derive(
                "prepared-table", "prepared.parquet", prepare,
                depends_on=["measurements.csv"], params={"scale": scale},
            )

            minimum = run.params_data["minimum-adjusted-value"]

            def summarize(destination: Path) -> None:
                frame = experiments.read_table(prepared)
                selected = frame.loc[frame["adjusted"] >= minimum, "adjusted"]
                summary = frame.iloc[:0].assign(
                    selected_rows=[len(selected)],
                    mean_adjusted=[float(selected.mean()) if len(selected) else None],
                )
                experiments.write_table(summary[["selected_rows", "mean_adjusted"]], destination)

            summary_file = run.derive(
                "summary-table", "summary.csv", summarize,
                depends_on=[prepared], params={"minimum-adjusted-value": minimum},
            )
            run.output(summary_file, name="summary.csv")

        print(f"Archive: {run.path}")
        print(f"Parameter changes: {run.changes['params']}")
        print(f"Reused: {run.reused_steps}")
        print(f"Rebuilt: {run.rebuilt_steps}")


if __name__ == "__main__":
    main()
