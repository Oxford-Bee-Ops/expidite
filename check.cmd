:: Run all static analysis checks.
:: The build (.github\workflows\ci.yml) runs the same checks without fixing anything: keep the two in sync.
cls
ruff format
ruff check --fix
ty check
mypy
:: shellcheck on Windows does not expand wildcards, so check each script in turn. The @ stops cmd echoing each
:: shellcheck command, so it prints nothing unless it finds a problem.
for %%f in (src\expidite_rpi\scripts\*.sh) do @shellcheck %%f
