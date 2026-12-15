# pexperiments

**Never worry about losing track of an experiment again.** Keep its inputs,
parameters, costly intermediates, and outputs together—and rerun only the steps
affected by a change.

`pexperiments` gives your research scripts a simple paradigm for inputs,
intermediates, and outputs. Import it, wrap the experiment, and declare the
files and parameters each expensive step depends on. It archives the script,
params, inputs, cached intermediates, outputs, and hashes for **reproducibility**
and **provenance**. Set `run-again: true` and it uses **content hashes** and
**dependency tracking** to reuse valid work and perform **incremental reruns**
of affected steps. CSV and Parquet support is available with the `tables` extra.
Archives go to a directory or an S3-compatible bucket such as ECS. No database
is required.

## The usual steps in an experiment

An experiment usually has a handful of familiar stages. Each one creates its
own opportunities to lose track of what happened:

1. **Choose the question and parameters.** Values get changed in code, copied
   between notebooks, or buried in a long command. The sibling
   `.params.yaml` keeps the run's named settings together, and the exact file is
   archived with the script.
2. **Gather the inputs.** A database query, CSV export, or Parquet file can
   change between runs, and the script often records neither which input it
   used nor which version. `run.input(...)` copies and hashes a file by default;
   for database work, register the exported query result or other concrete
   input artifact. Database access itself stays in your script and is optional.
3. **Prepare and transform data.** Cleaning, joins, feature generation, and
   other intermediates can take a long time to compute. Declare each costly
   stage with `run.derive(...)`, its upstream files, and the YAML parameters it
   actually uses. The library caches the result and hashes it.
4. **Explore or fit.** Sweeps and model fitting may build on earlier stages.
   Make each expensive stage a separate `derive` step. If a threshold changes,
   only the steps that use it and their downstream dependents need to run
   again. If an input or intermediate was edited, its hash no longer matches,
   so that cached result is not reused.
5. **Produce reports and outputs.** Plots, tables, model files, and summaries
   are easy to overwrite or detach from the run that created them.
   `run.output(...)` copies and hashes each registered result into the run
   archive. CSV and Parquet files remain ordinary files that other tools can
   read.
6. **Review, rerun, or share the result.** Later, it is often unclear which
   script, params, inputs, or intermediates produced a result, or what changed
   when rerunning only part of the work. The manifest records hashes, parameter
   changes, and reused/rebuilt steps. Set `run-again: true` to compare with the
   latest checkpointed run, including an interrupted run, and keep each new
   run as its own archive.

The library makes the experiment's file and parameter dependencies explicit.
It does not guess dependencies hidden inside a function or database query: list
the inputs and parameters each expensive step uses. That declaration is what
lets it reuse valid work and explain why a step ran again.

## Put this in your script

Here is a small experiment you can copy and run. Install CSV/Parquet support,
save the Python as `experiment.py`, and save the YAML below as
`experiment.params.yaml` in the same directory. The script creates its own
tiny input CSV if it does not exist.

```bash
python -m pip install 'pexperiments[tables]'
python experiment.py
```

```python
import csv
from pathlib import Path

import pexperiments


HERE = Path(__file__).resolve().parent
INPUT = HERE / "measurements.csv"


def make_features(frame, scale):
    """Create an intermediate table from the raw measurements."""
    result = frame.copy()
    result["adjusted"] = result["measurement"] * scale
    return result


def create_report(features, minimum):
    """Summarise the rows that pass the configured threshold."""
    selected = features.loc[features["adjusted"] >= minimum, "adjusted"]
    return features.iloc[:0].assign(
        selected_rows=[len(selected)],
        mean_adjusted=[float(selected.mean()) if len(selected) else None],
    )[["selected_rows", "mean_adjusted"]]


def main():
    # Create a small input file the first time, so this example runs on its own.
    if not INPUT.exists():
        # Open the CSV path for writing without adding blank lines between rows.
        with INPUT.open("w", newline="", encoding="utf-8") as stream:
            # Create a CSV writer for the synthetic measurements.
            writer = csv.writer(stream)
            # Write the column name expected by make_features.
            writer.writerow(["measurement"])
            # Add three sample measurements for the experiment.
            writer.writerows([[1.0], [2.5], [3.5]])

    # Start a run archive and load the sibling experiment.params.yaml settings.
    with pexperiments.start(__file__) as run:
        # Register the raw data so it is copied into the archive and hashed.
        raw = run.input(INPUT, name="measurements.csv")
        # Read the scale value used by the feature-generation step.
        scale = run.params_data["scale"]

        # Define how to build the Parquet intermediate if it cannot be reused.
        def build_features(destination):
            # Read the registered CSV input into a data frame.
            frame = pexperiments.read_table(raw)
            # Apply the feature transformation defined above.
            features = make_features(frame, scale)
            # Write the derived features as Parquet at the requested cache path.
            pexperiments.write_table(features, destination)

        # Reuse this intermediate only when its input, code, scale, and hash match.
        features_path = run.derive(
            "features", "features.parquet", build_features,
            depends_on=["measurements.csv"],
            params={"scale": scale},
        )

        # Read the threshold used to select rows in the final report.
        minimum = run.params_data["minimum-adjusted-value"]

        # Define how to build the CSV report from the cached Parquet features.
        def build_report(destination):
            # Read the intermediate table, reusing the Parquet file when valid.
            features = pexperiments.read_table(features_path)
            # Calculate the report values for this threshold.
            report = create_report(features, minimum)
            # Write the report as CSV at the requested cache path.
            pexperiments.write_table(report, destination)

        # Rebuild the report only if the features or its threshold changed.
        report_path = run.derive(
            "report", "report.csv", build_report,
            depends_on=[features_path],
            params={"minimum-adjusted-value": minimum},
        )
        # Copy the final CSV to outputs/ and record its checksum in the manifest.
        run.output(report_path, name="report.csv")

    # Show the archive directory created for this execution.
    print(f"Archived run: {run.path}")
    # Show which cached steps were reused from the previous run.
    print(f"Reused steps: {run.reused_steps}")
    # Show which steps ran their builder functions during this execution.
    print(f"Rebuilt steps: {run.rebuilt_steps}")


if __name__ == "__main__":
    main()
```

The matching `experiment.params.yaml`:

```yaml
archive: runs
run-again: true
scale: 2.0
minimum-adjusted-value: 4.0
```

Run `python experiment.py` again to reuse the Parquet features and report. Change
`scale` to rebuild both steps; change only `minimum-adjusted-value` to reuse the
features and rebuild the report. The input, both cached intermediates, report,
script, params, and hashes are saved under `runs/<run-id>/`.

The repository also includes [`mean_experiment.py`](examples/mean_experiment.py)
and an installed `pexperiments-demo` command for trying the example
without creating these files yourself.

## Install

Install the formats and storage backends you need:

```bash
python -m pip install 'pexperiments[tables]'
# For S3-compatible storage, including ECS:
python -m pip install 'pexperiments[tables,s3]'
```

The `tables` extra provides pandas and PyArrow for `.csv` and `.parquet` files.
The S3 extra provides boto3.

### Run the example from PyPI

You do not need to clone the repository to try the packaged example:

```bash
python -m pip install 'pexperiments[tables]'
pexperiments-demo
```

The command includes its own synthetic CSV and params file, writes an
`experiment-runs/` archive in the current directory, and prints the run
directory plus the steps it reused or rebuilt. Run it again with a changed
threshold to see selective reuse:

```bash
pexperiments-demo --minimum-adjusted-value 6.0
```

That reuses the Parquet preparation and rebuilds the CSV summary. Change
`--scale` to rebuild both steps. Choose another local or S3-compatible archive
with `--archive ./my-runs` or `--archive s3://bucket/prefix`.

## Walk-through: first run and a selective rerun

This example reads a CSV, creates a derived Parquet table, then creates a CSV
summary. It uses a tiny synthetic dataset included with the repository.

The script's sibling `mean_experiment.params.yaml` contains:

```yaml
archive: examples/runs
run-again: true
scale: 2.0
minimum-adjusted-value: 4.0
```

Run it from the repository root:

```bash
python examples/mean_experiment.py
```

The CSV contains measurements `1.0`, `2.5`, and `3.5`. The script scales them
to `2.0`, `5.0`, and `7.0`, writes the intermediate table as Parquet, filters
values below `4.0`, and writes the summary as CSV. The first run reports both
steps rebuilt:

```text
Parameter changes: {}
Reused: []
Rebuilt: ['prepared-table', 'summary-table']
```

The archive contains the inputs, the two cached derived tables, and the final
output. The key files look like this:

```text
examples/runs/<run-id>/
  manifest.json
  source/script.py
  source/params.yaml
  inputs/measurements.csv
  .cache/prepared.parquet
  .cache/summary.csv
  outputs/summary.csv
```

The summary file contains:

```csv
selected_rows,mean_adjusted
2,6.0
```

Now change only `minimum-adjusted-value` from `4.0` to `6.0` in the YAML and
run the same command again. Since `run-again` is true, the library selects the
latest checkpointed run, compares parameter values and artifact hashes, and
re-executes the script. The Parquet preparation step declares that it uses
`scale`, but not the minimum threshold, so it is reused. The summary step uses
the threshold, so it is rebuilt:

```text
Parameter changes: {'minimum-adjusted-value': {'before': 4.0, 'after': 6.0}}
Reused: ['prepared-table']
Rebuilt: ['summary-table']
```

The new archive retains both runs. Its summary is now:

```csv
selected_rows,mean_adjusted
1,7.0
```

Change `scale` instead and both steps are rebuilt: the Parquet result changes,
which changes the summary step's dependency hash. If an archived input or
cached artifact has been edited, its SHA-256 no longer matches the previous
manifest, so it is not trusted as a reusable cache entry. Modified artifacts
are listed in `run.changes` and the new manifest. A modified output is
regenerated when the script writes and registers that output again.

## Adapting an existing script

The intended migration is deliberately small: add the context manager, register
the input, wrap expensive derived-file steps with `derive`, and register final
outputs. For a complete, runnable version of that pattern, start with
[`examples/mean_experiment.py`](examples/mean_experiment.py) and its sibling
params file. It defines every function it calls and uses the included sample
CSV; replace its small calculation with the corresponding part of your script.

The params file is discovered as `<script-stem>.params.yaml`; pass `params=...`
to use another path. If `archive` is omitted from `start`, the library reads it
from `archive` or `archive-location` in that YAML.

`derive` declares the dependency graph. Every step should list the files it
reads and the subset of YAML parameters it uses. A step's fingerprint includes
the script hash, its declared dependency hashes, its declared params, and its
version string. Downstream steps depend on the derived file hash. Changing a
parameter only rebuilds steps that declare it, plus downstream steps whose
inputs then change. Changing the script invalidates derived steps because the
script hash is part of each fingerprint.

Pass `force=True` to `derive` or `derive_many` when mutable source data must be
read again even though the declared configuration is unchanged. The rebuilt
artifact keeps its normal fingerprint, so a later run can reuse the refreshed
result without another forced rebuild.

Use `version="2"` on a derive step when its implementation changes but the
script-level change is otherwise not meaningful to all steps. The source script
is currently hashed globally, so any script edit conservatively invalidates
all derived steps.

## CSV and Parquet

The table helpers use the file extension to select the format:

```python
frame = pexperiments.read_table("source.csv")
pexperiments.write_table(frame, "derived.parquet")
round_trip = pexperiments.read_table("derived.parquet")
pexperiments.write_table(round_trip, "report.csv")
```

The archive stores both formats as regular files and hashes their exact bytes.
You can also use your existing CSV or Parquet code; call `run.input`, `run.derive`,
and `run.output` with those files to register them.

## Archive locations

Local directory:

```python
with pexperiments.start(__file__, archive="./experiment-runs") as run:
    ...
```

S3-compatible bucket, including ECS:

```bash
export PEXPERIMENTS_S3_ENDPOINT_URL='https://ecs.example.invalid'
```

```python
with pexperiments.start(__file__, archive="s3://research-runs/team-a") as run:
    ...
```

Credentials use boto3's normal provider chain. The endpoint and credentials are
not written into manifests. When `run-again: true`, the library finds the latest
checkpointed run under the given directory or bucket prefix, including a run
that ended before its context manager completed. Local artifact hashes
are checked directly; for S3, the stored SHA metadata is checked and any cache
candidate is downloaded and re-hashed before reuse. The current run is uploaded
to a new run prefix at context exit. The temporary local staging directory is
kept for diagnosis and is not deleted automatically.

## Manifest and change report

Each run's `manifest.json` records its ID and timestamps, status, script and
params hashes, parameter values and changes, registered artifacts, each
artifact's size and SHA-256, dependency fingerprints, and which steps were
reused or rebuilt. In Python, inspect the same rerun information with:

```python
run.changes
run.reused_steps
run.rebuilt_steps
```

Each derived artifact record in `manifest.json` also has `rebuild_reasons`.
Rebuilt artifacts list causes such as `new_artifact`, `forced`,
`script_changed`, `parameter_file_changed`, `parameters_changed`,
`dependencies_changed`, `version_changed`, `artifact_modified`, or
`cache_unavailable`. Reused artifacts have an empty list. A script edit is
reported for every affected step because the full experiment script hash is
part of each step fingerprint.

The manifest is atomically checkpointed after each input, derived artifact, and
output is registered. If a process stops unexpectedly, the next run can reuse
completed artifacts from that interrupted run. `derive_many` applies the same
dependency and hash checks to independent artifacts. It checks the cache before
calling builders, limits concurrent builders with `max_workers`, and
checkpoints each completed artifact as it finishes.

Inputs are copied into the run by default. For a very large input,
`run.input(path, copy=False)` records its source path, size and hash without
copying bytes; that reference is not portable if the source file later moves.
Use `optional=True` only for inputs that are truly optional.

Parameter files are archived verbatim. Do not put passwords, API keys, or other
secrets in params files. Environment variables are not captured automatically.

## phistory

This complements [phistory](https://github.com/amorriso/phistory): phistory
records how a script was invoked; pexperiments records the inputs and
files produced by a run. They can be used together, but neither requires the
other.

## Scope

This library does not intercept arbitrary filesystem writes or database
queries. Register the files that matter and declare the dependencies that
control reuse. The explicit dependency graph is what makes selective reruns
understandable and reviewable. It does not promise bit-for-bit reproducibility
across different machines or package environments.

## License

MIT. See [LICENSE](LICENSE).

## Shared artifacts across experiments

Use a shared cache for an input produced once and consumed by independent
experiments. Choose a filesystem path or an `s3://bucket/prefix` location. For
S3, install `pexperiments[s3]` and configure standard AWS credentials. A shared
cache is independent of the archive configured for each run.

```python
with pexperiments.start(__file__) as run:
    cache = run.shared_cache(run.params_data["shared-cache"])
    contract = {"name": "measurements/2026", "schema": "measurements/1",
                "params": {"year": 2026}}
    history = cache.derive(**contract, producer="export/1",
                           dependencies={"source-version": "2026-01"},
                           build=lambda path: path.write_text("a,b\n1,2\n"))
    result = run.derive("summary", "summary.txt",
                        build=lambda path: path.write_text(history.path.read_text()),
                        depends_on=[history.path])
```

A different script can use `cache.require(**contract, revision=revision)` to
read an exact revision. Save the revision in a dataset manifest if later runs
must reproduce the same inputs. Without `revision`, `require` selects the
current revision. It never calls a builder. Both operations check the schema,
parameters and content checksum. A missing, incompatible or corrupt artifact
raises an exception. A changed producer or dependency requires an explicit
`refresh=True` on `derive`. Refresh retains previous immutable revisions.
If a payload is damaged but its manifest is intact, `repair=True` explicitly
builds a new revision while retaining the damaged revision for audit. A damaged
manifest requires administrative investigation or a new artifact name.

The builder writes one regular file to the supplied path. The returned object
contains `path`, `revision`, `sha256` and `metadata`. Treat the path as
read-only. Filesystem artifacts are read directly from shared storage. Remote
objects are downloaded to run scratch storage and removed after the run. The
run manifest records the
consumed revision and cache location. Add that path to a derived step's
`depends_on` to track the revision and verify the file remains intact. The
consumer remains responsible for validating the data format and declaring
source dependencies accurately.

Filesystem publication uses renewable directory leases and atomic hard-link
creation for each committed pointer. The shared filesystem must provide
cross-client atomic directory creation and hard links, and hosts should have
synchronized clocks. Upgrade every concurrent writer to version 0.4.3 or
later; earlier versions use advisory filesystem locks that may not coordinate
across hosts. S3 publication uses conditional updates and a renewable lease.
Store large objects within the
size limit supported by a single S3 PutObject request. The cache retains old
revisions and does not automatically delete them. `run-again` controls
run-local derived results independently of explicit shared-cache reads.
