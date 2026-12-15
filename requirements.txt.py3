# CI/Docker convenience file — installs ALL direct dependencies and build tools
# (runtime + every optional extra + offline packaging). Transitive dependencies are
# resolved automatically by pip and are intentionally omitted.
#
# The canonical dependency specification lives in pyproject.toml.
# If you only need the runtime package: pip install epmt
# For a specific extra:                 pip install epmt[test]
# For everything:                       pip install epmt[all]

# -- runtime ---------------------------------------------------------------
alembic
kneed
numpy>=2,<3
pandas>=2.2.2,<3
plotly
psycopg2-binary
py-cpuinfo
pyod
python-daemon
pytz
scikit-learn
scipy
six
SQLAlchemy>=2,<3

# -- offline distribution build ---------------------------------------------
build
setuptools>=80.9
wheel>=0.29.0

# -- devtest (linting / static analysis) ---------------------------------------
pylint
pytest

# -- docs ------------------------------------------------------------------
livereload
mkdocs>=1.6,<2
mkdocs-git-committers-plugin
mkdocs-theme-bootstrap4
