"""Synthetic CSV -> Parquet -> CSV experiment with incremental reruns."""

from pathlib import Path

import pexperiments


HERE = Path(__file__).resolve().parent


def main() -> None:
    with pexperiments.start(__file__) as run:
        source = run.input(HERE / "measurements.csv", name="measurements.csv")
        assert source is not None

        scale = run.params_data["scale"]

        def prepare(destination: Path) -> None:
            frame = pexperiments.read_table(source)
            frame["adjusted"] = frame["measurement"] * scale
            pexperiments.write_table(frame, destination)

        prepared = run.derive(
            "prepared-table", "prepared.parquet", prepare,
            depends_on=["measurements.csv"], params={"scale": scale},
        )

        minimum = run.params_data["minimum-adjusted-value"]

        def summarize(destination: Path) -> None:
            frame = pexperiments.read_table(prepared)
            selected = frame.loc[frame["adjusted"] >= minimum, "adjusted"]
            summary = frame.iloc[:0].assign(
                selected_rows=[len(selected)],
                mean_adjusted=[float(selected.mean()) if len(selected) else None],
            )
            pexperiments.write_table(summary[["selected_rows", "mean_adjusted"]], destination)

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
