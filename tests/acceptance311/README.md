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

## Medidas de diseño

Después de generar la matriz y de recorrer la demo, ejecutar desde la raíz del proyecto con CASE_DIR apuntando al directorio temporal de la matriz.

```sh
env -i PATH="$PATH" HOME="$CASE_DIR" PYTHON_DOTENV_DISABLED=1 PYTHONDONTWRITEBYTECODE=1 \
  PYTHONPATH="$PWD/tests/acceptance31:$PWD/tests/acceptance311" \
  .venv/bin/python tests/acceptance311/layout.py "$CASE_DIR"
```

En Browser abrir http://127.0.0.1:18768/20-inicio y repetir con cada clave de la primera columna de layout.csv. Los casos 20-previa y 20-seguimiento-detalle requieren un borrador vigente y una postulación registrada en la demo sintética. El generador usa sólo respuestas locales con los trabajadores desactivados. Sustituye formularios por contenedores y quita scripts, campos ocultos, enlaces y acciones antes de mostrar cada copia en un marco aislado. Detener con Ctrl+C al terminar.

Para cada marco medir innerWidth, innerHeight, scrollWidth menos clientWidth del documento, cantidad de enlaces de la barra lateral, borde inferior de la primera acción Ver y del primer Guardar, posiciones verticales de los indicadores y cantidad de tarjetas. Cero en una acción indica que no se encontró. La ficha desplegada se mide aparte de la lista cerrada.
