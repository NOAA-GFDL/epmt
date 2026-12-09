# CI/Docker convenience file — installs ALL direct dependencies
# (runtime + every optional extra).  Transitive dependencies are
# resolved automatically by pip and are intentionally omitted.
#
# The canonical dependency specification lives in src/pyproject.toml.
# If you only need the runtime package: pip install epmt
# For a specific extra:                 pip install epmt[test]
# For everything:                       pip install epmt[all]

# -- runtime ---------------------------------------------------------------
alembic
kneed
numpy==1.26.4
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

# -- devtest (linting / static analysis) ---------------------------------------
pylint
pytest

# -- docs ------------------------------------------------------------------
livereload
mkdocs
mkdocs-git-committers-plugin
mkdocs-theme-bootstrap4
