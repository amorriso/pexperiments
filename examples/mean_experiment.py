"""A tiny synthetic example of adapting an existing analysis script."""

import csv
import json
from pathlib import Path

import experiments


HERE = Path(__file__).resolve().parent
PARAMS = HERE / "mean_experiment.params.yaml"


def main() -> None:
    with experiments.start(__file__, archive=HERE / "runs", params=PARAMS) as run:
        source = run.input(HERE / "measurements.csv")
        assert source is not None

        def derive(destination: Path) -> None:
            with source.open(newline="", encoding="utf-8") as incoming:
                values = [float(row["measurement"]) for row in csv.DictReader(incoming)]
            destination.write_text(json.dumps({"count": len(values), "mean": sum(values) / len(values)}) + "\n")

        derived = run.cache_file("summary.json", derive)
        output = HERE / "summary.json"
        output.write_bytes(derived.read_bytes())
        run.output(output)
        print(f"Archived run at: {run.path}")


if __name__ == "__main__":
    main()
