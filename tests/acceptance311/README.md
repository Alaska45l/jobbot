# Acceptance 3.1.1 · escenarios y relevamiento de interfaz

Todo este trabajo se limita a `tests/acceptance311/` y copias nuevas bajo `/tmp`. No modifica producto, datos existentes, pruebas de `acceptance31`, ramas ni commits.

## Matriz reproducible

Genera cuatro casos independientes con 0, 2, 20 y 100 vacantes visibles. CIT y Web contienen avisos sintéticos; ATICMA aporta una empresa sintética sin vacante. En los casos no vacíos se reparten avisos entre CIT y Web. Hay nombres extensos, registros con localidad/jornada/contacto incompletos y entradas comunes.

```sh
CASE_DIR="$(mktemp -d /tmp/jobbot-acceptance311-XXXXXX)"
env -i PATH="$PATH" HOME="$CASE_DIR" PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1 \
  PYTHONPATH="$PWD/tests/acceptance31:$PWD/tests/acceptance311" \
  .venv/bin/python tests/acceptance311/generate_matrix.py "$CASE_DIR"
env -i PATH="$PATH" HOME="$CASE_DIR" PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1 \
  PYTHONPATH="$PWD/tests/acceptance31:$PWD/tests/acceptance311" \
  .venv/bin/python tests/acceptance311/verify_matrix.py "$CASE_DIR"
```

`generate_matrix.py` aborta si el destino no está vacío o si falla el guard DNS de `tests/acceptance31/sitecustomize.py`. Comprueba conteos con `jobbot.search.search()` al generar; el verificador vuelve a abrir cada caso, confirma las rutas de `search.paths()` dentro del caso, exactamente una empresa sin aviso, `PRAGMA integrity_check=ok` y cero intentos/outbox CIT. Cada caso trae `launch-commands.txt`; usa el puerto loopback 18767 y el lanzador habitual. Ejecutar un caso por vez:

```sh
/bin/sh "$CASE_DIR/vacantes-020/launch-commands.txt"
```

Al terminar, detener la instancia con Ctrl+C y comprobar que 18767 quedó cerrado. No correr dos casos simultáneamente.

## Relevamiento visual anterior

La guía de recorrido y medidas reales queda en `results.md`. Capturas iniciales mínimas en `evidence/`: Inicio, Buscar, Postulaciones y ficha CIT. Se documentan también límites de viewport y páginas/formularios secundarios. El Browser integrado de OpenMausBot es la única superficie permitida; no usar Chromium, Playwright local ni cambiar protecciones del navegador.
