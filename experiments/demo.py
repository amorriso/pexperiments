"""Installed command-line demonstration for experiment-archive."""

from __future__ import annotations

import argparse
import tempfile
from pathlib import Path

import yaml

import experiments


def main() -> None:
    # Create the command-line parser so users can customize the demo run.
    parser = argparse.ArgumentParser(description="Run the synthetic experiment-archive demo")
    # Let the caller send this run to a local directory or an S3-compatible bucket.
    parser.add_argument("--archive", help="Local archive directory or s3://bucket/prefix")
    # Let the caller change feature generation and observe downstream invalidation.
    parser.add_argument("--scale", type=float, help="Override the example's scale parameter")
    # Let the caller change only the report step's threshold.
    parser.add_argument("--minimum-adjusted-value", type=float,
                        help="Override the summary threshold to demonstrate selective reruns")
    # Parse the command-line options supplied by the user.
    args = parser.parse_args()

    # Find the packaged demo files next to this installed module.
    package_dir = Path(__file__).resolve().parent
    # Load the shipped defaults so the installed command works without extra files.
    params = yaml.safe_load((package_dir / "demo.params.yaml").read_text(encoding="utf-8"))
    # Apply a user-selected archive destination while keeping other defaults.
    if args.archive is not None:
        # Store the selected destination in the exact params snapshot for this run.
        params["archive"] = args.archive
    # Apply a user-selected scaling value when one was provided.
    if args.scale is not None:
        # This parameter affects the prepared Parquet table and its downstream report.
        params["scale"] = args.scale
    # Apply a user-selected report threshold when one was provided.
    if args.minimum_adjusted_value is not None:
        # This parameter affects the summary step but not feature preparation.
        params["minimum-adjusted-value"] = args.minimum_adjusted_value

    # Keep the overridden params file available while the run archives its copy.
    with tempfile.TemporaryDirectory(prefix="experiment-archive-demo-") as temp_dir:
        # Write a temporary sibling-style params file containing the effective settings.
        params_file = Path(temp_dir) / "demo.params.yaml"
        # Use readable YAML so the archived params snapshot is easy to inspect.
        params_file.write_text(yaml.safe_dump(params, sort_keys=False), encoding="utf-8")

        # Start the run; this archives the script and params and checks prior run hashes.
        with experiments.start(__file__, params=params_file) as run:
            # Register and archive the bundled synthetic CSV input.
            source = run.input(package_dir / "demo_measurements.csv", name="measurements.csv")
            # Confirm the required bundled example input was found.
            assert source is not None
            # Read the effective scale from the archived parameter configuration.
            scale = run.params_data["scale"]

            # Define how to create the intermediate Parquet table when it must be rebuilt.
            def prepare(destination: Path) -> None:
                # Load the registered CSV as a table.
                frame = experiments.read_table(source)
                # Calculate the scaled measurement column.
                frame["adjusted"] = frame["measurement"] * scale
                # Write the intermediate using the Parquet format from its suffix.
                experiments.write_table(frame, destination)

            # Reuse this cached step unless its input, scale, source script, or file hash changed.
            prepared = run.derive(
                "prepared-table", "prepared.parquet", prepare,
                depends_on=["measurements.csv"], params={"scale": scale},
            )

            # Read the effective threshold from the archived params configuration.
            minimum = run.params_data["minimum-adjusted-value"]

            # Define how to build the report from the prepared table when needed.
            def summarize(destination: Path) -> None:
                # Load the cached Parquet intermediate.
                frame = experiments.read_table(prepared)
                # Select adjusted values at or above the configured threshold.
                selected = frame.loc[frame["adjusted"] >= minimum, "adjusted"]
                # Build the one-row report while preserving the table's data-frame type.
                summary = frame.iloc[:0].assign(
                    selected_rows=[len(selected)],
                    mean_adjusted=[float(selected.mean()) if len(selected) else None],
                )
                # Write the report as CSV based on the requested destination suffix.
                experiments.write_table(summary[["selected_rows", "mean_adjusted"]], destination)

            # Reuse this report only when its prepared table and threshold still match.
            summary_file = run.derive(
                "summary-table", "summary.csv", summarize,
                depends_on=[prepared], params={"minimum-adjusted-value": minimum},
            )
            # Copy the report into outputs/ and include its checksum in the manifest.
            run.output(summary_file, name="summary.csv")

        # Show where the archived run was saved (or its local staging directory for S3).
        print(f"Archive: {run.path}")
        # Show which YAML values differed from the previous completed run.
        print(f"Parameter changes: {run.changes['params']}")
        # List cached steps whose hashes and declared dependencies allowed reuse.
        print(f"Reused: {run.reused_steps}")
        # List steps that executed their builder during this run.
        print(f"Rebuilt: {run.rebuilt_steps}")


if __name__ == "__main__":
    main()
