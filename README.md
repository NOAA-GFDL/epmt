# **Experiment Process / Metadata Tool** (`epmt`)

`epmt` collects metadata and performance data about shell processes, down to individual threads in individual
processes. Currently, `epmt` is particularly specialized for interfacing with Slurm batch jobs associated with
earth modeling workflows, but is generalizable to other computational workflow contexts. Its Python API
can also be used to analyze data in independently launched Jupyter notebooks.

[![readthedocs](https://app.readthedocs.org/projects/epmt/badge/?version=latest&style=flat)](https://epmt.readthedocs.io/en/latest/)
[![codecov](https://codecov.io/gh/NOAA-GFDL/epmt/branch/main/graph/badge.svg)](https://codecov.io/gh/NOAA-GFDL/epmt)
[![pylint](https://img.shields.io/badge/pylint-%E2%89%A58.7-brightgreen)](https://github.com/NOAA-GFDL/epmt/actions/workflows/pylint.yml)
[![weekly_cache_builds](https://github.com/NOAA-GFDL/epmt/actions/workflows/weekly_cache_builds.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/weekly_cache_builds.yml)
[![build_conda](https://github.com/NOAA-GFDL/epmt/actions/workflows/build_conda.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/build_conda.yml?query=branch%3Amain)
[![markdown lint](https://github.com/NOAA-GFDL/epmt/actions/workflows/md_lint.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/md_lint.yml)
[![spell check](https://github.com/NOAA-GFDL/epmt/actions/workflows/spell_check.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/spell_check.yml)

<!-- markdownlint-disable MD013 -->
**create_test_conda_env (Python 3.14):** [![3.14](https://github.com/NOAA-GFDL/epmt/actions/workflows/create_test_conda_env.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/create_test_conda_env.yml?query=branch%3Amain+python-version%3A3.14)

| Workflow                | SQLite                                                                                                                                                                                                                  | PostgreSQL                                                                                                                                                                                                                  |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **docker_build_test**   | [![sqlite](https://github.com/NOAA-GFDL/epmt/actions/workflows/docker_build_test.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/docker_build_test.yml?query=branch%3Amain+db_backend%3Asqlite)     | [![postgres](https://github.com/NOAA-GFDL/epmt/actions/workflows/docker_build_test.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/docker_build_test.yml?query=branch%3Amain+db_backend%3Apostgres)     |
| **build_and_test_epmt** | [![sqlite](https://github.com/NOAA-GFDL/epmt/actions/workflows/build_and_test_epmt.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/build_and_test_epmt.yml?query=branch%3Amain+db_backend%3Asqlite) | [![postgres](https://github.com/NOAA-GFDL/epmt/actions/workflows/build_and_test_epmt.yml/badge.svg)](https://github.com/NOAA-GFDL/epmt/actions/workflows/build_and_test_epmt.yml?query=branch%3Amain+db_backend%3Apostgres) |
<!-- markdownlint-enable MD013 -->

## Installation

Python 3.11 through 3.14 is supported. Build, test, and publishing pipelines use
Python 3.14. New Conda environments can use Python 3.14 without changing the
environment file.

Collection requires papiex's native libraries, supplied by the Conda environment
below. A Python-only pip installation can analyze previously collected data.
See the [installation guide](https://epmt.readthedocs.io/en/latest/INSTALL.html) and
[`DEVELOPER.md`](./DEVELOPER.md) for configuration and diagnostics.

### With `conda` (recommended)

The `conda` installation is currently favored as a quick-start for new users.

```bash
conda install conda-forge::epmt
```

### From repo checkout

The following creates a whole `epmt` conda environment with `epmt` accessible via an editable `pip` installation.

```bash
git clone https://github.com/NOAA-GFDL/epmt.git
cd epmt
conda env create -f environment.yaml
conda activate epmt
pip install -e src/
```

If you already have an environment created that you wish to install `epmt`, and it's already activated:

```bash
git clone https://github.com/NOAA-GFDL/epmt.git
cd epmt
pip install src/
```

### Verifying an Installation

The `check` command is a first-stop sanity-check of your `epmt` installation. Call it with

```bash
epmt check
```

Verify the version:

```bash
epmt -V
```

## Quickstart: Watch `epmt` work

Try wrapping your commands with `epmt start` / `epmt stop`:

```bash
epmt start
epmt run ./compute_the_world --debug
epmt stop
epmt submit
```

Or use the **--auto** (`-a`) flag to automate the start/stop cycle:

```bash
epmt -a run ./compute_the_world --debug
epmt submit
```

## Further Documentation

For detailed information on configuration, data collection, SLURM integration, database submission, analysis,
performance metrics, debugging, and CI/CD, see [DEVELOPER.md](DEVELOPER.md).
