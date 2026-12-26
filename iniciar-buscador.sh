#!/bin/sh
# Lanzador local. La primera instalación descarga las dependencias de Python.
set -eu
cd "$(dirname "$0")"
if [ ! -x .venv/bin/python ]; then
    python3 -m venv .venv
fi
if ! .venv/bin/python -c 'import jobbot, fastapi, jinja2, uvicorn, phonenumbers, PIL, email_validator, defusedxml; assert jobbot.__version__ == "3.0.0"' >/dev/null 2>&1; then
    .venv/bin/python -m pip install -c constraints.txt -e '.[cit]'
fi
# Sólo habilita el botón. Leer la página no consulta fuentes externas.
export JOBBOT_SEARCH_SOURCES="${JOBBOT_SEARCH_SOURCES-cit}"
echo 'Abrí http://127.0.0.1:8766/buscar cuando arranque el servidor. Ctrl+C para salir.'
exec .venv/bin/python -m jobbot search --serve
