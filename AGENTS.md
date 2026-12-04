# AGENTS.md

Monorepo of independently released Python packages under `packages/`, managed with `uv`. See [CONTRIBUTING.md](CONTRIBUTING.md) for adding packages and [PACKAGE_VERSIONING.md](PACKAGE_VERSIONING.md) for releases.

## Conventions

- PR titles use Conventional Commits. PRs are squash-merged and python-semantic-release parses the title.
- Sign off every commit (`git commit -s`). The DCO check is required.
- Lint from the repo root with the `ruff` version pinned in the root `pyproject.toml`: `ruff format --check` and `ruff check`.
- Dependencies are floor-only, with no upper bounds. Consumers own ceilings.
- Optional SDKs stay out of base dependencies: add a package extra and import the SDK lazily inside the helper.

## Typing

Type checking uses [ty](https://docs.astral.sh/ty/). It is scoped per package in `[tool.ty.src] include`, so adding a module to the checked set is opt-in. Today only the `overture_core` iceberg subpackage and its tests are included.

- Run it from the package directory: `uvx ty check`. The config, including the enabled opt-in rules, is in that package's `pyproject.toml`.
- Annotate every function in a checked module, including `-> None` on `__init__` and `__post_init__`.
- Add a new module to `include` when it is written, or the rules do not apply to it.
- Avoid `cast` and `Any`. Take untrusted data such as parsed TOML or JSON as `object` and narrow it with `isinstance` or a `TypeGuard`, so a bad value fails at load with a clear message.
- Use `Literal` types for closed sets of strings, and validate them at the boundary where untyped data enters.
- Import optional-extra types under `TYPE_CHECKING` and quote the annotation, so the base install does not need the extra.
- When a suppression is unavoidable, name the rule: `# ty: ignore[invalid-assignment]`. `blanket-ignore-comment` is an error.
- Checking tests is fine, but a test that deliberately breaks a type (frozen dataclass assignment, invalid literal) takes a named `# ty: ignore[...]`.
