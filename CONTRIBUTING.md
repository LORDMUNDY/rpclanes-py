```text
contributing

> setup
  python 3.11 or newer. no runtime dependencies.
  dev tools: pip install coverage mypy ruff

  python -m unittest discover -s tests   run the tests
  coverage run -m unittest discover -s tests && coverage report
  mypy --strict src tests                type check
  ruff check src tests                   lint
  python examples/simulated.py           offline demo

> rules
  - zero runtime dependencies, standard library only
  - behaviour matches the node version (LORDMUNDY/rpclanes)
  - every behaviour change comes with a test
  - public api changes update the type hints and the readme
  - commits follow conventional commits: feat, fix, docs, test,
    build, ci, chore

> pull requests
  open an issue first for anything larger than a fix, so the
  design can be agreed before the code is written.
```
