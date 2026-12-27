# H5 · JobBot 3.1.1 · relevamiento anterior y escenarios sintéticos

Fecha: 27/12/2026, Buenos Aires. Rama observada `feature/jobbot-3.1.1`, HEAD `ff4a186`; el árbol estaba limpio antes de esta entrega. No cambié rama, commit, producto ni pruebas anteriores. Las capturas son del navegador integrado OpenMausBot y del caso sintético de dos vacantes.

## Matriz reproducible

`generate_matrix.py` creó cuatro subcasos bajo `/tmp/jobbot-acceptance311-GS4PhR`; `verify_matrix.py` reabrió cada uno por el servicio real `jobbot.search.search()`:

| Vacantes visibles | CIT | Web | ATICMA con vacante | Empresa ATICMA sin vacante | Resultado | Aislamiento |
|---:|---:|---:|---:|---:|---|---|
| 0 | 0 | 0 | 0 | 1 | exacto | rutas HOME, catálogo, CIT, caché, candidato y temporal dentro de `vacantes-000`; dotenv desactivado |
| 2 | 1 | 1 | 0 | 1 | exacto | idem, `vacantes-002` |
| 20 | 10 | 10 | 0 | 1 | exacto | idem, `vacantes-020` |
| 100 | 50 | 50 | 0 | 1 | exacto | idem, `vacantes-100` |

Los casos 2/20/100 incluyen avisos con títulos y empresas largos y entradas con localidad, jornada o contacto incompletos. El generador prueba que la resolución DNS externa queda bloqueada. `PRAGMA integrity_check` dio `ok` en las tres bases de cada caso y CIT conservó `cit_attempts=0`, `cit_outbox=0`. El caso de dos vacantes se abrió por el lanzador habitual en `127.0.0.1:18767`, sin trabajadores; el servicio se detuvo al final.

Archivos para repetir: `generate_matrix.py`, `verify_matrix.py` y [README.md](/home/alaska45l/Projects/jobbot-3.0.1/tests/acceptance311/README.md). El puerto 18766 estaba ocupado por otro proceso, así que la instancia propia usó 18767; no lo detuve ni reutilicé.

## Recorrido visual y hallazgos

| Destino observado | Ruta real y resultado |
|---|---|
| Inicio | `/inicio`. Muestra ocho indicadores (publicadas hoy, entrevistas, vacantes, empresas, guardadas/preparar, postulaciones activas, recordatorios y avisos), coincidencias, recordatorios, estado de fuentes y accesos. En esta vista hay información repetida entre indicadores y paneles. |
| Buscar | `/buscar?q=caja%2C%20reposici%C3%B3n&city=`. Filtros por puesto, localidad, fuente, jornada, antigüedad, canal, orden y vencidas; tres contadores y lista tabular. El aviso largo crece a varias líneas; datos faltantes aparecen como “Sin informar”. |
| Guardadas | `/guardadas`. Cuatro pestañas (Todas, Favoritas, Guardadas, Por preparar); con fixture prístino muestra estado vacío y un acceso a Buscar. |
| Empresas / Explorar | El enlace Empresas lleva a `/buscar?section=companies`, titulado “Empresas sin vacante”. Muestra Cooperativa Horizonte Sintética. Conserva filtros de jornada y antigüedad aunque el directorio indica estar separado de vacantes. |
| “Postulaciones” de navegación | El enlace de la barra lleva a `/`, título “Vacantes del CIT”, la bandeja antigua. La URL intuitiva `/postulaciones` da 404. La página presenta subnavegación propia Avisos/Teléfono/Entregas/Historial/Descartados y contadores de avisos y SMTP, aunque arriba diga “Postulaciones”. |
| Seguimiento | `/seguimiento`. Registro SQLite separado, cinco contadores, filtros por vínculo/estado y un formulario manual largo. El texto aclara que no envía mensajes y exige fecha/canal para Postulada. |
| Currículums | `/curriculums`. Doce perfiles; cada tarjeta presenta vista previa, descarga y “Usar en borrador”. |
| Fuentes | `/fuentes`. Actualización manual de CIT, Web y ATICMA, estados y resumen del índice. Abrir la página no actualizó por red. En el caso sintético, CIT no tenía caché reciente, Web indicaba sitios no configurados y ATICMA figuraba correcta. |
| Configuración | `/configuracion`. Un formulario largo para perfil, presets y pesos de diez criterios. No lo envié. |
| Ficha CIT | `/avisos/1`. Diseño anterior con navegación horizontal y subnav separada; detalle, acciones Mover/Descartar y formulario “Preparar correo” con destinatario, asunto, mensaje, nombre de PDF y “Previsualizar correo”. La pantalla informa falta de configuración SMTP. No abrí enlaces externos ni accioné botones de envío/movimiento/descarte. |
| Preparación y PDF | `/preparar?...notice_id=1`. Diseño con la barra lateral nueva, paneles para CV/Typst y borrador, PDF incrustado real y texto explícito “Solo preparación local… nunca envía”. No envié ni copié el borrador. |
| Historial / descartados | `/historial` mostraba cero correos enviados y `/descartados` estaba vacío. `/telefono` y `/presenciales` también tenían estado vacío. |

**Inconsistencia principal visible:** Inicio, Buscar, Empresas, Guardadas, Seguimiento, CV y Configuración usan el shell reciente con navegación lateral; `/` y la ficha CIT usan cabecera/nav horizontal y otra subnav. El rótulo “Postulaciones” lleva al inbox de avisos CIT, mientras el seguimiento real está en otra entrada. El borrador por email de la ficha vuelve a enfatizar envío y SMTP, aunque la preparación Typst nueva declara explícitamente que sólo prepara.

No se enviaron correos, formularios ni postulaciones. Los botones POST de configuración, fuentes, mover/descartar, detalle CIT y seguimiento fueron inspeccionados pero no enviados. El único contenido de ejemplo fue sintético; no se abrió `example.test`.

## Tamaños del navegador

En `/inicio`, Browser reportó `window.innerWidth × innerHeight = 1280 × 720`, `devicePixelRatio=1`; `screen.width × screen.height = 1920 × 1080`. Esto confirma el tamaño físico reportado por la superficie, no una viewport de 1920×1080. No pude medir 1920×1080, 1366×768, 390×844 ni 360×800: el perfil activo sólo ofrece `core`, sin control para establecer viewport; el perfil `mobile` aparece disponible, no montado. No usé marcos, resize JS ni navegador alternativo. Esas cuatro medidas quedan pendientes para una sesión con emulación nativa habilitada.

## Evidencia visual inicial

- `evidence/01-inicio-antes.png`
- `evidence/02-buscar-antes.png`
- `evidence/03-postulaciones-cit-antigua.png`
- `evidence/04-ficha-cit-antes.png`
- `evidence/05-preparar-preview-typst.png`
- `evidence/06-empresas-sinteticas.png`

## Recorrido reproducible de lectura

1. Ejecutar los dos comandos del README en un temporal vacío y guardar la ruta impresa por el generador.
2. Lanzar `vacantes-002/launch-commands.txt`; abrir `http://127.0.0.1:18767/inicio` en Browser y leer el viewport con `window.innerWidth`, `window.innerHeight`, `screen.width` y `screen.height`.
3. Seguir la barra Inicio → Buscar → Guardadas → Empresas → Postulaciones → Seguimiento → Currículums → Fuentes → Configuración. Registrar el href de Postulaciones (`/`) y el 404 de `/postulaciones`.
4. En Buscar, usar `q=caja,reposición&city=`; abrir ficha CIT sintética mediante `/avisos/1`; inspeccionar formularios sin enviarlos. Desde Estudio de preparación abrir `/preparar?...notice_id=1` y observar el PDF incrustado.
5. Abrir Historial, Descartados, Teléfono y Entregas presenciales; no usar acciones POST. Detener el proceso con Ctrl+C y comprobar que 18767 se cerró.

Esta fase es sólo referencia visual y preparación. No incluye rediseño, viewport móvil, ni aprobación funcional de la versión completa.
