#!/bin/sh
# Lanzador local. La primera instalación descarga las dependencias de Python.
set -eu
cd "$(dirname "$0")"
if [ ! -x .venv/bin/python ]; then
    python3 -m venv .venv
fi
if ! .venv/bin/python -c '
from importlib.metadata import version
import jobbot, dotenv, fastapi, jinja2, uvicorn, phonenumbers, PIL, email_validator, defusedxml
expected = "3.3.1"
raise SystemExit(not (jobbot.__version__ == version("jobbot") == expected))
' >/dev/null 2>&1; then
    .venv/bin/python -m pip install -c constraints.txt -e '.[cit]'
fi
# Sólo habilita los botones de fuentes públicas. Leer la página no consulta fuentes externas.
# Precedencia: entorno exportado > .env > valor predeterminado (cit,aticma si ATICMA_FILE tiene valor).
if [ -z "${JOBBOT_SEARCH_SOURCES+x}" ]; then
    JOBBOT_SEARCH_SOURCES="$(.venv/bin/python -c '
import os
from pathlib import Path
from dotenv import dotenv_values
env_file = Path(".env")
file_env = dotenv_values(env_file) if env_file.is_file() else {}
if "JOBBOT_SEARCH_SOURCES" in file_env and file_env["JOBBOT_SEARCH_SOURCES"] is not None:
    val = file_env["JOBBOT_SEARCH_SOURCES"]
else:
    aticma = os.environ["ATICMA_FILE"] if "ATICMA_FILE" in os.environ else (file_env.get("ATICMA_FILE") or "")
    val = "cit,aticma" if aticma else "cit"
print(val, end="")
')"
    export JOBBOT_SEARCH_SOURCES
fi
PORT="${JOBBOT_PORT-8766}"
echo "Abrí http://127.0.0.1:${PORT}/inicio cuando arranque el servidor. Ctrl+C para salir."
exec .venv/bin/python -m jobbot --cit-serve --sin-trabajadores --despacho-manual --cit-port "$PORT"
