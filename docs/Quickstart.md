# EPMT Quickstart

## Install

Install the Python package using conda-forge:

```bash
conda install conda-forge::epmt
epmt -V
epmt check
```

For source installations and native instrumentation requirements, see the
[installation guide](INSTALL.md). EPMT no longer provides a standalone release
bundle or installer script.

## Configure

User overrides belong in the installed package's `settings.py`. Locate it with:

```bash
python -c "import epmt; from pathlib import Path; print(Path(epmt.__file__).parent / 'settings.py')"
```

Templates are available in the checkout's `preset_settings/` directory.
The default database is in-memory SQLite, suitable for ephemeral testing.
For persistent data, configure file-backed SQLite or PostgreSQL as described in
the [developer guide](DEVELOPER.md).

## Usage

Examples are available in the checkout's `src/epmt/test/shell/` directory.
For a simple workload:

```bash
epmt start
epmt run /bin/sleep 1
epmt stop
epmt submit
```

Submission is normally performed outside the instrumented job.

### Automatic instrumentation using SLURM

The checkout's `utils/SLURM/` directory contains task prolog and epilog scripts.
Set their `EPMT` variable to the absolute path of the installed `epmt` command
before configuring SLURM to use them:

```bash
command -v epmt
```

Using configured prolog and epilog scripts allows jobs to be instrumented
automatically, except for job tags (`EPMT_JOB_TAGS`) and process tags (`PAPIEX_TAGS`).

```bash
SLURM_TASK_SCRIPT_DIR=/path/to/epmt-checkout/utils/SLURM
srun -n1 \
    --task-prolog="${SLURM_TASK_SCRIPT_DIR}/slurm_task_prolog_epmt.sh" \
    --task-epilog="${SLURM_TASK_SCRIPT_DIR}/slurm_task_epilog_epmt.sh" \
    sleep 1
```

For jobs submitted with `sbatch`, configure `TaskProlog` and `TaskEpilog` in
`slurm.conf` using the absolute paths of these scripts.

## Testing

Tests can modify the configured database and shared temporary paths. Run the
full suite in a disposable container with a test-only database, not on a shared
host or against production data. See the
[local testing safety notes](DEVELOPER.md#local-testing-safety).

From a development checkout:

```bash
TZ=UTC python -m pytest src/epmt/test/
```

Native instrumentation and SLURM tests require their corresponding libraries,
permissions and running daemons.
