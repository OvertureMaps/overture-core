# Contributing

This is a monorepo: each directory under [`packages/`](packages) with a `pyproject.toml` and a `tests/` directory is an independent, publishable Python package, managed with [`uv`](https://docs.astral.sh/uv/).

## Adding a new package

```bash
mkdir packages/my_package && cd packages/my_package
uv init --lib --name my-package
```

A package needs, at minimum:
- `pyproject.toml`: standard `uv`/setuptools project config, plus dynamic versioning and release config (see [Versioning](#versioning) below).
- `.python-version`: the Python version CI installs for this package.
- `my_package/`: the importable package.
- `tests/`: pytest suite (`testpaths = ["tests"]` in `pyproject.toml`).
- `README.md`: what it's for, how to use it.

That's it: [`.github/workflows/test_python.yml`](.github/workflows/test_python.yml) and [`.github/workflows/publish_packages.yml`](.github/workflows/publish_packages.yml) auto-discover any directory under `packages/` matching that shape, no workflow edits required. [`.github/workflows/lint.yml`](.github/workflows/lint.yml) covers the whole repo through the root `pyproject.toml`'s `ruff` config.

### Documentation

The [docs site](https://labs.overturemaps.org/overture-core/) is built from docstrings and package READMEs, and publishes on merge to `main`. New modules in an existing package appear automatically. A new package needs:

- `docs/my_package.md` containing `{% include-markdown "../packages/my_package/README.md" %}`
- entries in `mkdocs.yml` under `nav`, `mkdocstrings.handlers.python.paths` and `api-autonav.modules`
- a link in both `docs/index.md` and `docs/reference/index.md`

README links must be absolute URLs, because the site and PyPI both render READMEs outside the repo. Ruff requires a docstring on every public module, class, method and function outside tests, so new code reaches the API reference documented. Don't list modules in a README: describe each module's scope in its docstring, which the API reference shows. Nested lists need a 4-space indent and a blank line before the first item. Preview from the repo root:

```bash
uv run --only-group docs mkdocs serve
```

### Versioning

There's no `version` field to maintain by hand. Each package uses [`setuptools-scm`](https://setuptools-scm.readthedocs.io/) for dynamic, tag-derived versioning and [python-semantic-release](https://python-semantic-release.readthedocs.io/) to decide *when* and *what* to release from your PR title, see [`PACKAGE_VERSIONING.md`](PACKAGE_VERSIONING.md) for the full flow. **PRs are squash-merged, so the PR title must itself be Conventional Commits** (e.g. `fix: handle empty release list`), that's the line PSR parses, and PSR figures out which package(s) it applies to from which files the commit touched, not from a scope. A new package needs:

```toml
[project]
name = "my-package"
dynamic = ["version"]

[build-system]
requires = ["setuptools>=77.0.3", "setuptools_scm>=8.0", "wheel"]
build-backend = "setuptools.build_meta"

[tool.setuptools_scm]
root = "../.."
tag_regex = "^my_package-v(?P<version>.*)$"
git_describe_command = "git describe --dirty --tags --long --match 'my_package-v*'"

[tool.semantic_release]
commit_parser = "conventional-monorepo"
tag_format = "my_package-v{version}"
allow_zero_version = true

[tool.semantic_release.commit_parser_options]
path_filters = ["."]
```

Publishing a new package to PyPI also needs a one-time trusted-publisher setup, see [`PACKAGE_VERSIONING.md`](PACKAGE_VERSIONING.md).

### PyPI metadata

`publish_packages.yml` runs `twine check --strict` on every build, so a package's metadata has to satisfy PyPI's actual upload validation, not just build without erroring. Include at least:

```toml
[project]
license = "MIT" # SPDX expression; don't also add a "License :: ..." classifier, setuptools rejects the combination
license-files = ["../../LICENSE"]
keywords = ["overture", "overturemaps", "..."]
classifiers = [
    "Development Status :: 4 - Beta",
    "Intended Audience :: Developers",
    "Operating System :: OS Independent",
    "Programming Language :: Python :: 3",
    "Programming Language :: Python :: 3.11", # one line per supported version
]

[project.urls]
Homepage = "https://github.com/OvertureMaps/overture-core"
Source = "https://github.com/OvertureMaps/overture-core/tree/main/packages/my_package"
Issues = "https://github.com/OvertureMaps/overture-core/issues"
```

### Coverage floor

CI fails a package's tests if coverage drops below **95%**. Add `pytest-cov` as a dev dependency and set the floor in `pyproject.toml`:

```toml
[project.optional-dependencies]
dev = ["pytest>=9.1.1", "pytest-cov>=7.0.0"]

[tool.coverage.run]
source = ["my_package"]

[tool.coverage.report]
fail_under = 95
show_missing = true
```

## Cross-package dependencies

Reference a sibling package by version range in `dependencies`, and add a `[tool.uv.sources]` path override so local dev/test resolves it from the checkout instead of PyPI:

```toml
dependencies = ["overture-serverless>=0.1.0"]

[tool.uv.sources]
overture-serverless = { path = "../overture_serverless" }
```

The `tool.uv.sources` override is dev-only: it never ends up in the built package's metadata, so published wheels resolve the dependency from PyPI like anyone else's install would.

## Local development

```bash
cd packages/my_package
uv sync --extra dev
uv run pytest -v
uv run ruff format .
uv run ruff check .
```

Install the pre-commit hook once per clone if you want formatting caught before you push:

```bash
uv tool install pre-commit
pre-commit install
```
