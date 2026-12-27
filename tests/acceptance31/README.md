# Escenario sintético de aceptación 3.1

El generador crea un entorno descartable sin consultar la red ni abrir la interfaz. No pisa archivos existentes. `PYTHON_DOTENV_DISABLED=1` se define antes de importar módulos de JobBot. El lanzador preparado usa un `HOME`, caché, `TMPDIR` y bases dentro del escenario; `sitecustomize.py` bloquea resolución y conexiones Python fuera de loopback.

## Preparación y verificación de servicios

Desde la raíz del proyecto, en `feature/jobbot-3.1`, prepará dos escenarios independientes para no mezclar el estado de escritorio y móvil:

```sh
umask 077
DESKTOP_CASE="$(mktemp -d /tmp/jobbot-acceptance31-desktop-XXXXXX)"
MOBILE_CASE="$(mktemp -d /tmp/jobbot-acceptance31-mobile-XXXXXX)"
for CASE_DIR in "$DESKTOP_CASE" "$MOBILE_CASE"; do
  env -i PATH="$PATH" HOME="$CASE_DIR" PYTHON_DOTENV_DISABLED=1 \
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD/tests/acceptance31" \
    .venv/bin/python tests/acceptance31/generate_scenario.py "$CASE_DIR"
  env -i PATH="$PATH" HOME="$CASE_DIR/home" PYTHON_DOTENV_DISABLED=1 \
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD/tests/acceptance31" \
    .venv/bin/python tests/acceptance31/verify_scenario.py "$CASE_DIR"
done
```

El verificador consulta `jobbot.search.paths()` y `search.search()` reales. Actualiza Web sin sitios configurados para producir un error local controlado que conserva la caché anterior; actualiza ATICMA leyendo un JSON local sin URL; luego verifica Caja/CIT, Reposición/Web, condiciones y filtros. La caché efectiva es `data/jobbot-search.sqlite`, dentro de cada `CASE_DIR`. La salida esperada incluye cuatro líneas `OK`.

El escenario trae un aviso CIT editable y descartable, un contacto sintético común (`example.test`), Caja con jornada completa en Mar del Plata, Reposición con jornada parcial en Batán, una empresa ATICMA sin vacante y un perfil apto para Typst. No hay trabajadores, borradores ni intentos CIT. No se ejecuta una sincronización durante la preparación.

## Lanzador aislado

Revisá `manifest.json`, verificá que el puerto local `18766` esté libre y ejecutá `sh launch-commands.txt` desde su propio directorio. `env -i` evita heredar variables del shell; se desactiva dotenv; el guard de red sólo permite loopback. El lanzador debe conservar `--sin-trabajadores`. No agregues SMTP, `CIT_AUTO_PROFILES`, destinos reales ni direcciones distintas de datos sintéticos. Detené el proceso con Ctrl+C y comprobá que el puerto quedó cerrado antes de usar el otro escenario.

## Recorrido de 14 pasos: escritorio y móvil

Completá los 14 pasos primero en `DESKTOP_CASE` con viewport de escritorio. Después repetí los mismos 14, desde cero, en `MOBILE_CASE` con viewport de dispositivo móvil. No reutilices el estado entre ciclos. Ambos usan el mismo equipo y el servidor en `127.0.0.1`; la prueba móvil cubre diseño adaptable y persistencia local en un viewport angosto, no acceso desde un teléfono físico.

1. Iniciar el lanzador del escenario elegido y abrir la búsqueda en `127.0.0.1:18766`; confirmar que cargue en el viewport de ese ciclo.
2. Actualizar fuentes. Confirmar el error de Web y que la reposición de caché anterior siga visible; comprobar que ATICMA se lea del archivo local.
3. Buscar `caja, reposición`; confirmar que aparezcan ambos puestos.
4. Filtrar por fuente, jornada y localidad. Verificar Caja/CIT/completa/Mar del Plata y Reposición/Web/parcial/Batán.
5. Ordenar por fecha y compatibilidad; comprobar que cada orden responda a su criterio.
6. Abrir la explicación de compatibilidad y revisar criterio, estado y detalle. No aceptar evidencia inventada.
7. Guardar un puesto sintético y confirmar que figure guardado.
8. Añadir una nota ficticia y comprobarla al volver al listado.
9. Preparar el CV de demostración para un puesto. Confirmar que sólo se prepara y no se registra un envío.
10. Generar y abrir el PDF Typst; revisar que sólo contenga datos sintéticos.
11. Registrar una postulación simulada dentro del seguimiento. No enviar correo, formulario ni WhatsApp.
12. Abrir el historial y verificar estado, nota y cambios realizados.
13. Detener el lanzador con Ctrl+C, volver a iniciarlo en el mismo `CASE_DIR` y confirmar que estado, nota e historial persistan. Hacer este reinicio en ambos ciclos.
14. Recargar y comprobar que búsqueda, filtros, explicación, guardado, nota, preparación/PDF, registro e historial siguen disponibles tras el reinicio, sin crear duplicados. Registrar por separado evidencia de escritorio y móvil.

## Límites y evidencias

Antes y después de cada ciclo, revisar que rutas de `manifest.json` pertenezcan a su `CASE_DIR`, que `data/candidato-sintetico.json` tenga modo `0600`, que `cit_attempts` siga vacío y que no haya borradores. Mantener el proceso en loopback y detenerlo al terminar.

La preparación y el verificador no prueban la interfaz ni renderizan el PDF. El recorrido de interfaz debe esperar la integración H2/H3 y la asignación de navegador. La emulación móvil no acredita persistencia en un dispositivo separado, porque exponer el servicio en la red está fuera del alcance autorizado.
