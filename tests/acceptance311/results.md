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

## Validación posterior 3.1.1 · intento del 27/12/2026

Rama observada: `feature/jobbot-3.1.1`, HEAD `5c9bcf3`. El árbol estaba limpio al iniciar. No se repitió la suite automatizada.

### Acceso visual y capturas

- La pestaña Browser integrada abrió `about:blank`, pero al navegar a `http://127.0.0.1:18767/inicio` devolvió `Navigation failed: net::ERR_SOCKS_CONNECTION_FAILED`.
- El perfil del Browser montado es `core`; no expone control de viewport. La lista local de la superficie tampoco reporta herramienta de emulación/tamaño. La llamada previa a perfiles indica que `mobile` existe pero no está activo y que activarlo requiere reiniciar el servidor MCP. No se cambió esa configuración ni se usó navegador alternativo.
- La página `about:blank` informó viewport real `1280×720`, pantalla `1920×1080`, `devicePixelRatio=1`. La resolución física no se tomó como viewport de escritorio.
- En el host, el puerto `18767` no tenía proceso escuchando al comprobarlo. No se inició ni detuvo otro proceso.
- No se generaron capturas posteriores ni copias estáticas de respuestas: sin acceso al HTML renderizado actual, una maqueta manual no serviría como evidencia de la implementación. Las seis capturas `*-antes.png` permanecen intactas; no prueban el estado posterior.
- En consecuencia, no hay mediciones posteriores para `1920×1080`, `1366×768`, `390×844` ni `360×800`; tampoco se verificaron scroll horizontal, posición de la primera vacante, acciones visibles, recorrido interactivo ni persistencia en esta pasada.

### Defectos reproducibles pendientes de validación visual

Los siguientes pasos y resultados fueron reportados por la auditoría funcional de CARBON sobre `3d4ace2..d6bc756`, antes de `5c9bcf3`. No se reprodujeron de nuevo en Browser durante este intento, por lo que conviene confirmar que el commit correctivo los resolvió:

1. **Ficha muestra vencimiento de una fuente en vez del consolidado.** Datos sintéticos: una oferta con origen viejo `until=2026-12-10` y republicación más reciente `until=2027-01-15`. CARBON reportó que la búsqueda consolidaba `row.until=2027-01-15`, pero la ficha mostraba la fecha vieja desde `origins[0]`. Abrir `/buscar?q=repositora` y comparar vigencia con “Vence”. Caso contradictorio: orígenes `2026-12-15`/`2027-01-20`; el consolidado debe quedar sin fecha y la ficha no debe presentar una como confirmada.
2. **Edición rápida desde `por_preparar` descarta el cambio de estado.** Con fixture sintético `state=por_preparar`, `version=1`, desde `/buscar?q=cajera` cambiar el selector de ficha a `Guardada` y enviar el formulario con retorno a Buscar. CARBON observó respuesta 303 de éxito, pero SQLite quedó `por_preparar`, `version=2` e historial repetido. Confirmar tras el arreglo que el estado cambie una sola vez o que la transición se bloquee con explicación; nunca reportar éxito si se descartó.
3. **Vistas CIT sin nonce para atajos.** CARBON reportó `<script nonce>` en `/inicio` pero no en `/` ni `/avisos/1` (vistas con `data-nav-item`/`details.disclosure`), por lo que atajos de shell podían faltar bajo CSP. Comprobar presencia del script autorizado en `/`, `/avisos/1`, `/telefono`, `/presenciales`, `/historial` y `/descartados`, y que la política CSP continúe activa.

### Recorrido para retomar

1. Abrir la instancia sintética de `vacantes-002` con el Browser integrado y corregir primero la ruta `127.0.0.1:18767` o la conectividad del proxy del Browser; no reutilizar el puerto 18766.
2. Habilitar el perfil móvil mediante el mecanismo administrado por OpenMausBot, si está disponible, y medir viewport real en las cuatro resoluciones. Si no se habilita, crear sólo entonces una página local de medición con copias estáticas de respuestas sintéticas observadas en el Browser, sin scripts de producto ni formularios; probar cada copia en `iframe srcdoc` y medir `scrollWidth` contra `clientWidth`. Etiquetar ese resultado como CSS estático, no como validación funcional.
3. Repetir el recorrido sin POST de envío: Inicio → Explorar → ficha → Guardadas → Preparar → Postulaciones/seguimiento; abrir CIT y su vista previa con perfil sintético completo, detenerse antes de “Confirmar envío”; inspeccionar Empresas, CV, Fuentes, Configuración, Teléfono, Presencial, Historial y Descartados.
4. Guardar capturas posteriores de Inicio, Explorar, Postulaciones, ficha y vista móvil bajo `evidence/`, indicando ruta, caso sintético y resolución. Verificar explícitamente que no se produjo ningún envío.

**Estado de aceptación:** incompleta. Sin evidencia visual posterior ni medidas verificables; los tres defectos enumerados requieren confirmación en el commit actual.

## Revisión final de ASTRA · 27/12/2026

El bloqueo de conexión del intento anterior se resolvió al iniciar la instancia aislada. Los tres defectos anteriores tienen regresiones aprobadas desde 5c9bcf3. Comprobé además el cambio de Por preparar a Guardada después de recargar y la navegación con j en la lista CIT. La fecha consolidada se verificó en las pruebas de rutas.

### Recorrido interactivo en Browser a 1280×720

- Escenario de 20 vacantes. Sin localidad aparecen las 20. Con Mar del Plata quedan 13. El directorio de empresas muestra una empresa sin vacante.
- Guardé desde Inicio, pasé por Guardadas y preparé el CV. Volví a la ficha, cambié Por preparar a Guardada, recargué y registré una postulación ficticia con fecha y canal Correo. Comprobé Activas, detalle e historial y persistencia tras reiniciar.
- Busqué Caja desde Inicio, abrí la ficha compartida, revisé la ficha CIT y el borrador con CV_Caja_Reposicion. Confirmar envío quedó visible y sin pulsar. Se usó una dirección ficticia de example.org sin contraseña ni transporte habilitado.
- Revisé Empresas, Mis CV, Configuración, Fuentes, Por revisar, Teléfono, Presencial, Historial y Descartados. La barra lateral conserva los seis destinos. Los cuatro escenarios pasaron la comprobación de integridad de SQLite CIT. Cero intentos y un único borrador manual. Instancias de prueba detenidas.
- En la revisión visual reduje la altura de los avisos, prioricé Ver oportunidad, junté los botones en móvil y destaqué el seguimiento para las candidaturas ya registradas. El puesto almacenado se conserva como título cuando el análisis de texto no lo reconoce, sin alterar la selección del perfil.
- 276 pruebas aprobadas sin omisiones. Una advertencia de Starlette por httpx.

### Maquetación en Browser

Las imágenes 01 a 06 son anteriores, con dos vacantes. Las imágenes 07 a 12 corresponden a la aplicación interactiva con 20 vacantes, con recortes de la ficha y la vista previa. Las imágenes 13 a 18 corresponden a copias estáticas, con 100 vacantes en 13 y 20 en las demás. No se recibió la captura original de Alaska.

layout.csv contiene 63 vistas y escenarios por cuatro tamaños, 252 mediciones sin desbordes de documento. Los cuatro indicadores quedan en una fila o dos de dos. En Inicio y Explorar con resultados, los dos botones de la primera tarjeta entran en pantalla. En Explorar a 360×800 quedan sólo dos píxeles de margen con el texto más largo de la prueba. La ausencia de desborde no descarta recortes internos.

El navegador integrado permite interacción a 1280×720. Falta probar la aplicación interactiva a 1920×1080, 1366×768, 390×844 y 360×800, incluidos gestos y teclado móvil. La aceptación completa queda pendiente.
