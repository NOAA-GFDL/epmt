# Building the Documentation

Documentation source files live in `docs/`. The [MkDocs](https://www.mkdocs.org/)
configuration is `mkdocs.yml` at the repository root.

A specific configuration worthy of note is:

`use_directory_urls: false`

This ensures hyperlinks generated lead to direct HTML files, not directories containing index.html files.

## Building Docs Locally

Run these commands from the repository root. Install MkDocs:

```sh
pip install -r requirements-docs.txt
```

To serve a live-updating local preview:

```sh
mkdocs serve
```

Then visit <http://127.0.0.1:8000> in your browser.

To build the static site (outputs to `site/` at the repository root):

```sh
mkdocs build
```

## Read the Docs Deployment

Docs are automatically built and hosted by [Read the Docs](https://readthedocs.org/)
on pushes to `main`. The configuration is in `.readthedocs.yaml` at the repository root.
