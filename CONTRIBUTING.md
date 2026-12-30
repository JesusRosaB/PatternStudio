# Contributing

For anything larger than a small fix, open an
[issue](https://github.com/JesusRosaB/PatternStudio/issues) first, so that the approach can be agreed on.

## Setup

Python 3.12 or later.

```bash
git clone --branch v2.1.0 https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python -m venv .venv
source .venv/bin/activate        # PowerShell: .venv\Scripts\Activate.ps1
pip install -e ".[dev,kafka]"
```

On Windows with Python 3.12, `pip install -e` does not work in a folder whose path has letters such as `ú`; use
Python 3.13 or later there, or another folder.

## Checks

These are the checks that CI runs. They must pass:

```bash
ruff check patternstudio scripts examples tests/unit tests/integration tests/conftest.py tests/benchmarks/runtime_bench.py
ruff format --check patternstudio scripts examples tests/unit
mypy patternstudio
pytest tests/unit
```

- After changing a route of the API, run `python scripts/export_openapi.py` and commit the result. A test
  fails while the committed file differs.
- After changing the regular expression check, also run `python scripts/regex_worst_case.py`.
- The tests use the same random inputs on every run. `HYPOTHESIS_PROFILE=random` tries new ones.
- The Kafka tests need Docker:

  ```bash
  docker compose -f docker-compose.runtime.yml up -d kafka kafka-init
  PATTERNSTUDIO_KAFKA=127.0.0.1:29092 python -m pytest -m integration tests/integration
  ```

  Those that cut a broker off or stop it need three brokers, and are skipped without them. The other tests
  run on the three as well, with three replicas:

  ```bash
  docker compose -f tests/integration/docker-compose.three.yml up -d
  python tests/integration/cluster.py   # waits until they are in sync
  export PATTERNSTUDIO_CLUSTER=1 PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094
  python -m pytest -m integration tests/integration
  docker compose -f tests/integration/docker-compose.three.yml down -v
  ```

  `PATTERNSTUDIO_NO_SKIPS=1` makes every skipped test a failure, as in CI.

- The tests of the three machines start their own containers, need Docker with about 5 GB of memory and no broker, and
  are skipped without their variable. The first line of each file says how to run it:

  ```bash
  PATTERNSTUDIO_HA=1 python -m pytest -m integration tests/integration/test_ha_stack.py
  PATTERNSTUDIO_HA=1 python -m pytest -m integration tests/integration/test_certificate_renewal.py
  PATTERNSTUDIO_HA=1 python -m pytest -m integration tests/integration/test_ha_faults.py -k killed   # more than an hour without -k
  PATTERNSTUDIO_UPGRADE=1 python -m pytest -m integration tests/integration/test_upgrade_from_2_0.py -s
  PATTERNSTUDIO_MOVE=1 python -m pytest -m integration tests/integration/test_move_to_three_brokers.py -s
  ```

## Web console

The source is in `ui/` (React, TypeScript, Vite) and needs Node.js 24. The built files in
`patternstudio/api/ui/` are committed, so that users need no Node.js. Do not edit them by hand.

```bash
cd ui
npm ci
npm run dev          # http://localhost:5173/ui/, with the API expected on 127.0.0.1:8000
```

CI runs these checks. Commit the result of the build together with the change:

```bash
npm run typecheck
npm test
npm run build
npx playwright install chromium firefox webkit   # once
npm run e2e
```

`npm run e2e` opens the built console in Chromium, Firefox and WebKit (`npm run e2e -- --project=chromium` for
one of them). Each test starts its own `scripts/console_demo.py`, a server
in memory with example rules and a stand-in for the AI provider; `PYTHON` can name the Python to use. Start that
script by hand to look at the console without Kafka, a key or a database.

- After a change of `docs/api/openapi.json`, run `npm run types`.
- After a change of `patternstudio/ir/models.py`, the templates or the examples of the prompt, run
  `python scripts/export_ui_fixtures.py`, and bring `ui/src/rule/model.ts` in line with the model.
- Every text is in `ui/src/i18n/en.ts` and `es.ts`. Colours are in `ui/src/styles/tokens.css`.
- `ui/screenshots.mjs` takes the pictures of the README again, against `scripts/console_demo.py`, and
  `scripts/readme_gifs.py` makes the animations from its frames; the first lines of the script say how. Look at each
  picture before you commit it: it must show example data only.
- The console loads nothing from other hosts, and its content security policy blocks inline scripts.

## Changes

- A fix comes with a test that fails without it.
- Do not run the formatter on the whole repository: the code of v1 (`api/`, `flink_job/`, `frontend/`) keeps
  its own style and gets no new features.
- Update the documents that describe what you change. State only what you have checked.
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`,
  `docs:`, ...) in plain English. Do not add attribution trailers such as `Co-Authored-By`.
- Never commit keys, tokens or `.env` files.

Contributions are published under the [MIT license](LICENSE).
