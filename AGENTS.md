# AGENTS.md

Monorepo of independently released Python packages under `packages/`, managed with `uv`. See [CONTRIBUTING.md](CONTRIBUTING.md) for adding packages and [PACKAGE_VERSIONING.md](PACKAGE_VERSIONING.md) for releases.

## Conventions

- PR titles use Conventional Commits. PRs are squash-merged and python-semantic-release parses the title.
- Sign off every commit (`git commit -s`). The DCO check is required.
- Lint from the repo root with the `ruff` version pinned in the root `pyproject.toml`: `ruff format --check` and `ruff check`.
- Dependencies are floor-only, with no upper bounds. Consumers own ceilings.
- Optional SDKs stay out of base dependencies: add a package extra and import the SDK lazily inside the helper.
- Public classes and functions use Google-style docstrings. Document parameters with `Args`, results with `Returns`, failures with `Raises`, and dataclass fields with `Attributes`. Ruff's `D1` rules require a docstring on every public module, class, method and function outside tests.
- API docs are generated from docstrings; don't hand-maintain API listings. `uv run --only-group docs mkdocs build --strict` must pass.
- `overture_core.iceberg.tables.toml` owns durable Iceberg table identity and schema metadata: logical names, catalog/database resolution, fields and nullability, nested fields, partitioning, and table properties. Domain packages must not duplicate that metadata.
- `overture_core` owns table registry parsing and validation; `overture_spark.iceberg` owns generic Spark/DDL conversion and namespace verification. Domain packages own table-specific behavior such as Violation Store merge and row execution.

## Typing

All packages ship a PEP 561 `py.typed` marker and are checked across every module and test file with [ty](https://docs.astral.sh/ty/) using the shared root `ty.toml`. Ruff's `ANN` rules enforce parameter and return annotations on all non-test code. The `types` job in `.github/workflows/lint.yml` runs `ty` and verifies `py.typed` in each built wheel.

- Run `ty` from the repo root the same way CI does: `uv run ty check --project packages/<pkg> --config-file ty.toml --python packages/<pkg>/.venv`.
- Annotate every function and method in package source code, including `-> None` on `__init__` and `__post_init__`.
- Avoid `cast` and `Any` outside untyped SDK boundaries (boto3, PySpark JVM, Airflow, JSON). Take untrusted data such as parsed TOML or JSON as `object` and narrow it with `isinstance` or a `TypeGuard`, so a bad value fails at load with a clear message.
- Use `Literal` types for closed sets of strings, and validate them at the boundary where untyped data enters.
- Import optional-extra types under `TYPE_CHECKING` and quote the annotation, so the base install does not need the extra.
- When a suppression is unavoidable, name the rule: `# ty: ignore[invalid-assignment]`. `blanket-ignore-comment` is an error.
- Tests are checked by `ty`; a test that deliberately breaks a type (frozen dataclass assignment, invalid literal) takes a named `# ty: ignore[...]`.
