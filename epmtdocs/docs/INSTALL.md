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
python -m pip install -e src/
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

Papiex is an environment dependency, not part of EPMT's Python distribution.
Test jobs and the complete Docker test environment in
`Dockerfiles/Dockerfile.rocky-8-epmt-test` use `environment.yaml`, then install
EPMT from the checkout. They do not build Python, SQLite, or release tarballs.
No EPMT-specific collector installer or native archive is required.

The tag-triggered `pip_publish.yml` workflow still builds Python-only artifacts
and publishes them to PyPI using trusted publishing. The `build_conda.yml`
workflow checks the local Conda recipe; Conda publishing is managed separately
through conda-forge.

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
