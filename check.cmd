:: Run all static analysis checks.
:: The build (.github\workflows\ci.yml) runs the same checks without fixing anything: keep the two in sync.
cls
ruff format
ruff check --fix
ty check
pyright
mypy
