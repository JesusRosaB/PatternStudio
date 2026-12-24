# Contributing

For anything larger than a small fix, open an
[issue](https://github.com/JesusRosaB/PatternStudio/issues) first, so that the approach can be agreed on.

## Setup

Python 3.12 or later.

```bash
git clone https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python -m venv .venv
source .venv/bin/activate        # PowerShell: .venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

## Checks

These are the checks that CI runs. They must pass:

```bash
ruff check patternstudio scripts examples tests/unit
ruff format --check patternstudio scripts examples tests/unit
mypy patternstudio
pytest -m "not integration and not benchmark"
```

- After changing a route of the API, run `python scripts/export_openapi.py` and commit the result. A test
  fails while the committed file differs.
- After changing the regular expression check, also run `python scripts/regex_worst_case.py`.
- The tests use the same random inputs on every run. `HYPOTHESIS_PROFILE=random` tries new ones.
- The Kafka tests need Docker:

  ```bash
  docker compose -f docker-compose.runtime.yml up -d kafka kafka-init
  pip install -e ".[dev,kafka]"
  PATTERNSTUDIO_KAFKA=localhost:29092 python -m pytest -m integration tests/integration
  ```

## Changes

- A fix comes with a test that fails without it.
- Do not run the formatter on the whole repository: the code of v1 (`api/`, `flink_job/`, `frontend/`) keeps
  its own style and gets no new features.
- Update the documents that describe what you change. State only what you have checked.
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`,
  `docs:`, ...) in plain English. Do not add attribution trailers such as `Co-Authored-By`.
- Never commit keys, tokens or `.env` files.

Contributions are published under the [MIT license](LICENSE).
