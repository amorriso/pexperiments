# pexperiments

Managing experiments is hard. You wait hours for a script to finish, then
realise you used the wrong threshold in the final report. Can you reuse the
data you spent all afternoon preparing? Has anyone changed the input file
since then? And which version of the script did you run?

Tell `pexperiments` which files and settings each step uses. When you rerun
the script, **it works out what it can reuse and does only the work it has
to.** Change just the threshold and you get a new report without spending
another afternoon preparing the same data.

Each run keeps a copy of your script, settings, inputs and results together,
so you can always see what produced a particular result.

## Install

Use Python 3.10 or later. For the example, install the table helpers for CSV
and Parquet files (pandas and PyArrow).

```bash
python -m pip install 'pexperiments[tables]'
```

For S3-compatible storage, including ECS, install `pexperiments[tables,s3]`
instead. This adds boto3. For local files without table helpers, install
`pexperiments` on its own.

## Try it in a terminal

The demo comes with sample data and settings. Run it in an empty directory.

```bash
pexperiments-demo
```

The demo doubles three measurements to get 2, 5 and 7. It saves those values
in a Parquet file, then writes a CSV summary of values at or above 4.
Open `outputs/summary.csv` in the printed archive directory under
`experiment-runs/`. Two values qualify, and their average is 6.

Now raise the threshold to 6 in the same directory.

```bash
pexperiments-demo --minimum-adjusted-value 6.0
```

Only 7 qualifies. The new run keeps the prepared data and recalculates the
summary. Look for these lines in the terminal.

```text
Reused: ['prepared-table']
Rebuilt: ['summary-table']
```

You can also change the multiplier with `--scale 3` or choose a different
archive with `--archive ./my-runs` or `--archive s3://bucket/prefix`.

> **Which command gave you yesterday’s result?** If your scripts use
> `argparse`, try [phistory](https://pypi.org/project/phistory/). It gives
> each script its own history of commands you can copy, paste and run again.

## Use it in your own script

Here is the same calculation in two files you can edit. Save both in a new
directory. The script creates the sample CSV on its first run.

### 1. Save the settings as `experiment.params.yaml`

```yaml
archive: runs                # Keep each run in its own folder under runs/
run-again: true              # Look for work saved by the previous run
scale: 2.0                   # Multiply each measurement by this number
minimum-adjusted-value: 4.0  # Include values at or above this threshold
```

### 2. Save the script as `experiment.py`

```python
from pathlib import Path

import pandas as pd
import pexperiments

# Keep the sample CSV next to this script. Leave any edits you make intact.
source = Path(__file__).with_name("measurements.csv")
if not source.exists():
    source.write_text("measurement\n1.0\n2.5\n3.5\n", encoding="utf-8")

# start() finds experiment.params.yaml using the script's name.
# The with block opens a new archive and records the run when it ends.
with pexperiments.start(__file__) as run:
    # Save a copy of the input and a checksum that identifies its contents.
    raw = run.input(source, name="measurements.csv")
    scale = run.params_data["scale"]

    # A builder is a function that writes one file. pexperiments supplies
    # the destination and calls the function only when it needs a fresh file.
    def prepare(destination):
        frame = pexperiments.read_table(raw)
        frame["adjusted"] = frame["measurement"] * scale
        pexperiments.write_table(frame, destination)

    # derive() returns a path whether it builds the file or reuses it.
    prepared = run.derive(
        "prepared-table",                 # Name shown in the run report
        "prepared.parquet",               # File to keep in the cache
        prepare,                          # Pass the function without calling it
        depends_on=["measurements.csv"],  # Name registered by run.input()
        params={"scale": scale},          # Only scale affects preparation
    )

    minimum = run.params_data["minimum-adjusted-value"]

    def summarize(destination):
        # Read the file returned by the first step and keep qualifying values.
        values = pexperiments.read_table(prepared)["adjusted"]
        selected = values[values >= minimum]

        # Write a single row with the count and average.
        summary = pd.DataFrame({
            "selected_rows": [len(selected)],
            "mean_adjusted": [selected.mean()],
        })
        pexperiments.write_table(summary, destination)

    # This step uses the prepared file and the threshold. A change to
    # scale reaches this step through the contents of the prepared file.
    report = run.derive(
        "summary-table", "summary.csv", summarize,
        depends_on=[prepared],
        params={"minimum-adjusted-value": minimum},
    )

    # Put a copy in outputs/ so you can find it without opening the cache.
    run.output(report, name="summary.csv")

print("Archive:", run.path)
print("Reused:", run.reused_steps)
print("Rebuilt:", run.rebuilt_steps)
```

### 3. Run it twice

```bash
python experiment.py
python experiment.py
```

The first run builds both files. The second reuses both. Each run gets its
own directory, so you can compare the results later.

```text
runs/<run-id>/
  manifest.json
  source/script.py
  source/params.yaml
  inputs/measurements.csv
  .cache/prepared.parquet
  .cache/summary.csv
  outputs/summary.csv
```

For a version with a separate input CSV, see
[`examples/mean_experiment.py`](examples/mean_experiment.py).

On network shares that restrict timestamp or permission changes, archive
copies keep the file contents and use the metadata the filesystem allows.
Checksums and cache reuse depend on the contents. File read and write
errors still stop the run.

## How selective reruns work

With `run-again: true`, your script runs from the top each time. For each
`derive` call, the library checks the latest saved run in the archive.
Try one change at a time and run `python experiment.py` again.

| Change since the last run | Prepared table | Summary |
| --- | --- | --- |
| No changes | Reuse | Reuse |
| Raise the threshold from 4 to 6 | Reuse | Rebuild |
| Change the scale from 2 to 3 | Rebuild | Rebuild |
| Edit a measurement in the CSV | Rebuild | Rebuild |
| Edit the Python script, even a comment | Rebuild | Rebuild |

Each step has a fingerprint made from the full script hash, the step version,
its declared parameters and its dependencies. List every file and setting
the builder reads. If a rebuilt file has identical contents, downstream
steps can still reuse their results.

A cached file must match its saved SHA-256 checksum. Inspect `run.changes`
for modified files. The script registers final outputs again on each run.

Use `version="2"` to signal a change outside the script, such as an updated
helper in another module.

Pass `force=True` to `derive` or `derive_many` when mutable source data must be
read again even though the declared configuration is unchanged. The rebuilt
artifact keeps its normal fingerprint, so a later run can reuse the refreshed
result without another forced rebuild.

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
run manifest records the consumed revision and cache location. Add that path to a derived step's
`depends_on` to track the revision and verify the file remains intact. The
consumer remains responsible for validating the data format and declaring
source dependencies accurately.

Filesystem publication uses renewable directory leases and atomic hard-link
creation for each committed pointer. The shared filesystem must provide
cross-client atomic directory creation and hard links, and hosts should have
synchronized clocks. Upgrade every concurrent writer to version 0.4.3 or
later. Earlier versions use advisory filesystem locks that may not coordinate
across hosts. S3 publication uses conditional updates and a renewable lease.
Store large objects within the size limit supported by a single S3 PutObject request. The cache retains old
revisions and does not automatically delete them. `run-again` controls
run-local derived results independently of explicit shared-cache reads.

## Configuration and reference

### Settings and inputs

The params file is discovered as `<script-stem>.params.yaml`. Pass `params=...`
to use another path. If `archive` is omitted from `start`, the library reads it
from `archive` or `archive-location` in that YAML.

Inputs are copied into the run by default. For a very large input,
`run.input(path, copy=False)` records its source path, size and hash without
copying bytes. That reference is not portable if the source file later moves.
Use `optional=True` only for inputs that are truly optional.

Parameter files are archived verbatim. Do not put passwords, API keys, or other
secrets in params files. Environment variables are not captured automatically.

### CSV and Parquet

The table helpers choose the format from the file extension. You can also
use your own file readers and writers. For database queries, register the
exported result as an input.

### Archive locations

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
are checked directly. For S3, the stored SHA metadata is checked and any cache
candidate is downloaded and re-hashed before reuse. The current run is uploaded
to a new run prefix at context exit. The temporary local staging directory is
kept for diagnosis and is not deleted automatically.

### Manifest and change report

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
`cache_unavailable`. Reused artifacts have an empty list.

The manifest is atomically checkpointed after each input, derived artifact, and
output is registered. If a process stops unexpectedly, the next run can reuse
completed artifacts from that interrupted run. `derive_many` applies the same
dependency and hash checks to independent artifacts. It checks the cache before
calling builders, limits concurrent builders with `max_workers`, and
checkpoints each completed artifact as it finishes.

## Scope

You choose which files to register. The library does not monitor arbitrary
file writes or database queries. Results can vary across machines and
package environments.

## License

MIT. See [LICENSE](LICENSE).
