# EPMT Installation Guide

EPMT collects metadata and performance data about jobs, processes and threads.
It uses **papiex** for process monitoring and is intended for batch or ephemeral jobs.

## Install with Conda

```bash
conda install conda-forge::epmt
```

## Install from a checkout

Create the development environment from the repository root:

```bash
conda env create -f environment.yaml
conda activate epmt
```

To install into an existing Python environment:

```bash
python -m pip install ./src
```

EPMT is distributed as a Python package, not a standalone executable bundle.
Process instrumentation also requires the papiex native libraries; a Python-only
installation can still be used to analyze previously collected data.

EPMT locates the native libraries using `EPMT_INSTALL_PREFIX` first, then an
`install_prefix` in `settings.py`, a Python papiex package, the active
`CONDA_PREFIX`, and finally the legacy bundled location. The selected prefix
must contain `lib/libpapiex.so` and `lib/libmonitor.so`.

## Verify installation

```bash
epmt -V
epmt check
```

`epmt check` reports which database, collection, performance-counter and staging
capabilities are available. Missing capabilities do not cause a nonzero exit
status: for example, an analysis-only install does not need papiex. Database
access is still needed for submission and analysis. Use `epmt -vv check` for
technical diagnostics. See the [developer guide](DEVELOPER.md) for configuration details.

## Build the Python distribution

Install the Python build tools once, then build the source distribution from
the repository root:

```bash
python -m pip install build 'setuptools>=80.9' wheel
make python-dist
python -m pip install src/dist/epmt-*.tar.gz
```

With the build tools installed, `make python-dist` needs neither network access
nor a C compiler. It does not bundle native libraries. For collection, install
the prebuilt collector separately:

```bash
conda install conda-forge::papiex==2.3.16
```

CI and the test-release images use `ci/install_papiex.sh` to install this package
and its native dependencies into a dedicated prefix without installing or
changing Python. Set `EPMT_INSTALL_PREFIX` to that prefix when it is separate
from the active Conda environment. No papiex source build or archive is required.

`make docker-dist` builds the Python distribution inside the retained Docker
build environment. The `build_conda.yml` workflow checks the local Conda recipe;
Conda publishing is managed separately through conda-forge.

## Perf event system setting

Hardware and software counters may require a less restrictive kernel setting:

```bash
cat /proc/sys/kernel/perf_event_paranoid
# An administrator can adjust this according to the site's security policy:
# sysctl kernel.perf_event_paranoid=1
```

This is needed only for metrics exposed by
[PAPI](http://icl.utk.edu/papi/), [libpfm](http://perfmon2.sourceforge.net/) and
[perf events](https://www.kernel.org/doc/html/latest/admin-guide/perf-security.html).
