# Contributing

## Workflow

- `main` holds released versions; `dev` is the integration branch.
- Every change gets its own branch from the latest `dev`
  (`feature/…`, `fix/…`, `refactor/…`, `docs/…`), and its pull request targets `dev`.
- Commits follow [Conventional Commits](https://www.conventionalcommits.org)
  (`feat:`, `fix:`, `refactor:`, `test:`, `docs:`, `chore:`, `ci:`).
- Significant design choices get an ADR in `docs/adr/` (copy `0000-template.md`),
  including the alternatives that were rejected.

## Before opening a pull request

```bash
make install     # once: virtualenv + pre-commit hooks
make lint typecheck test
```

CI runs the same checks on Python 3.11-3.13, runs the Makefile on Windows
under both `cmd.exe` and Git bash, and blocks merging when any fail, including
test coverage below 90%. A separate smoke job polls the live feeds once.

## Code conventions

- **Layering:** `cli` → `ingest` → `sources` / `sinks` → `events`, `config`,
  `errors`. A layer only imports from layers to its right.
- **Docstrings** on every public module and class, and on any function whose
  name does not fully explain it. Comments explain *why*, not *what*.
- **Types everywhere:** `mypy --strict` covers `src`, `scripts` and `tests`.
- **Time:** every timestamp is timezone-aware UTC (`ruff`'s `DTZ` rules
  enforce it). Convert to Montréal time only for display.
- **Errors:** raise subclasses of `PipelineError` for expected failures; let
  genuine bugs propagate.
- **Tests never use the network:** HTTP is mocked with `responses`; see
  `tests/conftest.py`. Test path handling with relative and absolute paths.
- **Honesty about the data:** never fabricate history or fill gaps silently.
  If the source cannot tell us something, the code and docs say so.
