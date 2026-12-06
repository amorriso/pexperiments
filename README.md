# experiment-archive

Small, opt-in run archives for ordinary Python research scripts. Add one
context manager around an existing script; explicitly register the files that
matter. A run keeps the script, its `.params.yaml`, a manifest, registered
inputs, cached derived files and outputs together.

It has no database dependency. Inputs can be ordinary files, or a script can
skip registering inputs entirely. The archive destination can be a local
directory or an S3-compatible bucket, including ECS configured with its S3
endpoint.

## Minimal adoption

Install locally with `python -m pip install -e .`, then give an existing script
a sibling parameter file named `script.params.yaml`:

```yaml
archive: ./experiment-runs
input: data.csv
```

Wrap the old body in the context manager and use one `run.input` and one
`run.output` call:

```python
from pathlib import Path
import experiments  # module name is intentionally short

with experiments.start(__file__, archive="./experiment-runs") as run:
    source = run.input("data.csv")       # copied and checksummed by default
    result = old_analysis_function(source)
    result.to_csv("summary.csv", index=False)
    run.output("summary.csv")            # archived with the run
```

`start` loads the matching params file automatically. Pass `params=...` to use
another path. You can read `run.params_data` for the parsed YAML mapping. No
database, decorator, framework, or rewrite of the analysis is needed.

## Inputs, cache, and outputs

```python
with experiments.start(__file__, archive="./experiment-runs") as run:
    raw = run.input("source.csv")
    derived = run.cache_file("clean/derived.csv", build_derived, key="v1")
    run.output("chart.png")
    run.write_json("summary.json", {"rows": 100})
```

`cache_file(name, build, key=...)` gives `build` a destination path. The
builder writes the file there. The default cache key uses the script hash,
params hash, registered input hashes and artifact name; provide a key when
your transformation has other dependencies. Reusing the same explicit
`run_id` resumes a local run and reuses its cache. Resume fails closed if the
script or params changed. Each run gets a unique ID by default.

Registered inputs are copied into the archive by default. For a large file,
`run.input(path, copy=False)` records its original path, size and SHA-256 without
copying the bytes. This is a reference, not a portable copy. Use
`optional=True` for genuinely optional files. Environment variables and
database credentials are never captured automatically.

The archive layout is plain files, so it can be inspected without this
package:

```text
<archive>/<run-id>/
  manifest.json
  source/script.py
  source/params.yaml
  inputs/...
  .cache/...
  outputs/...
```

## ECS or other S3-compatible storage

Install the optional client and point the archive at a bucket:

```bash
python -m pip install 'experiment-archive[s3]'
export EXPERIMENT_ARCHIVE_S3_ENDPOINT_URL='https://ecs.example.invalid'
```

```python
with experiments.start(
    __file__, archive="s3://research-runs/team-a",
) as run:
    ...
```

Credentials use the standard boto3 provider chain (environment, shared AWS
config, or role). Pass `s3_endpoint_url=` to `start` instead of using the
environment variable when preferred. The endpoint and credentials are not
written to the manifest. S3-compatible uploads happen when the context exits;
the local staging directory is retained for diagnosis and is not automatically
deleted.

## phistory

This library complements [phistory](https://github.com/amorriso/phistory):
phistory records how a script was invoked; experiment-archive records the
script, parameters and artifacts for a run. Both are optional and can be used
together. Do not put secrets in command-line arguments or params files.

## Example

Install the package, then run the standalone synthetic example:

```bash
python -m pip install -e .
python examples/mean_experiment.py
```

It creates `examples/runs/` from a small generated CSV. No private or external
dataset is needed.

## Current scope

This first version focuses on transparent file-based provenance. It does not
intercept arbitrary filesystem writes, capture database queries, serialize
Python objects, or promise bit-for-bit reproducibility across machines. A
script must register important inputs and outputs explicitly. S3 runs are
published as immutable run prefixes; local runs support explicit-ID resume.

## License

MIT. See [LICENSE](LICENSE).
