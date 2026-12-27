# INVARIANT Systems · JobBot 3.0.1

- [x] HELIUM implementó la identificación persistente de CIT desde caché para Gestionar aviso. Informó compilación y 11 comprobaciones sintéticas aisladas exitosas. ASTRA verificó rama, cinco archivos modificados y git diff --check.
- [x] SOL revisó CIT. Pasaron ocho casos de búsqueda y las comprobaciones de identidad por huella. Reprodujo dos enlaces al mismo aviso local sin huella desde dos entradas públicas distintas.
- [x] HELIUM corrigió la asociación ambigua y agregó la regresión. Informó 12 comprobaciones sintéticas exitosas, con tres filas y un solo enlace local para el caso de SOL. ASTRA revisó la unicidad en ambos lados y git diff --check. Pendiente revisión final de SOL.
- [x] HELIUM creó `.venv` local aislado (`constraints.txt` + `.[cit,dev]`) y ejecutó la suite completa de pytest con dependencias reales: 211 passed, 2 skipped (OCR Tesseract `spa`/`eng`), 0 failed, 1 warning de Starlette/httpx. Código de salida 0.
- [x] LUNA verificó el lanzador habitual con `.venv/bin/jobbot` real en una copia temporal del lanzador, rama autorizada y datos sintéticos aislados. Servidor escuchó sólo en `127.0.0.1:18766` con `--cit-serve --sin-trabajadores`; ATICMA desde JSON sintético apareció en Empresas sin vacante. Recorrido de interfaz búsqueda → Gestionar aviso → preparar → vista previa → abrir PDF completado con perfil sintético y Typst real. Vista previa mostró Confirmar envío, no se pulsó. Base temporal: `cit_outbox=[(borrador, manual)]`, `cit_attempts=0`; no se observaron workers. La primera preparación sin perfil sintético devolvió 422 (protección esperada de modo demostración); tras configurar un candidato sintético temporal, completó correctamente. Servicio propio detenido, puerto cerrado; bases, configuración y PDF quedaron bajo `/tmp/jobbot-luna-aUMLOC`, sin tocar datos reales ni CV.
- [x] ASTRA revisó la entrega de HELIUM, la auditoría de CARBON sobre privacidad, migraciones y respaldos sintéticos y el recorrido de LUNA. Cierre del objetivo con los cinco cambios heredados presentes y git diff --check limpio.
- [x] Alaska levantó el bloqueo de HELIUM High y confirmó Google personal Free con cuota incluida, sin créditos extra ni fallback.
- [x] HELIUM implementó el lanzador integrado sin trabajadores y agregó pruebas. Informó ocho controles sintéticos exitosos con sustitutos parciales, incluida vista previa en borrador sin intentos, migraciones y respaldos sintéticos. ASTRA verificó sh -n y git diff --check.
- [x] SOL confirmó la corrección del doble enlace y llegó a vista previa y PDF con dobles de prueba y direcciones sintéticas example.com. Cero intentos de envío. ASTRA revisó el lanzador y las expectativas de regresión.
- [x] HELIUM corrigió los pendientes de prioridad 1: `iniciar-buscador.sh` resuelve `JOBBOT_SEARCH_SOURCES` vía `python-dotenv` con precedencia entorno exportado > `.env` > defaults respetando vacío explícito (y agrega `dotenv` al chequeo de imports); `search.py` conserva la entrada pública CIT sin huella ante dos avisos locales ambiguos (3 resultados y 2 enlaces `/avisos/11` y `/avisos/22`); `tests/test_search.py` usa `example.com`, centinelas async en `jobbot.cit.web`, pruebas de precedencia con `.env` sintético y filtro `source="CIT"` en `dup_res` (corregido tras el primer run real de pytest).
- [x] ASTRA habilitó OCR en .venv/share/jobbot/tessdata con spa.traineddata oficial de tesseract-ocr/tessdata_fast 4.1.0 y un enlace al eng.traineddata instalado. check_ocr y .venv/bin/pytest -q -rs -p no:cacheprovider pasaron. 213 aprobadas en 12,89 s, sin omisiones ni fallos. Un aviso de deprecación de Starlette por httpx.
- [x] CARBON aprobó calidad y regresiones sin defectos reproducibles; LUNA verificó lanzador, ATICMA, gestión y vista previa/PDF con datos sintéticos, cero intentos y sin workers.
- [x] ASTRA verificó carpeta, rama y cinco cambios heredados al inicio. No se detectaron procesos de AppuBot. Alaska confirmó Codex Plus incluido para esta fase, sin fallback.

ASTRA mantiene este registro. La directiva de 3.1 autoriza consolidar en un commit local los cambios en src/jobbot/cit/search_web.py, src/jobbot/cit/templates/search.html, src/jobbot/search.py, src/jobbot/search_refresh.py y tests/test_search.py. Usar únicamente datos sintéticos aislados en este proyecto.

## JobBot 3.1 · Intelligence & Experience · 27/12/2026
Objetivo diario en Mar del Plata. Primero buscar, explicar compatibilidad, guardar, preparar CV y retomar sin pérdidas. Sin envíos ni publicaciones.
- [x] H1 ASTRA revisó los cinco cambios heredados y los de lanzador, CLI y servicio. Alineó paquete, instalación editable y lanzador en 3.0.1. sh -n correcto, pytest con OCR local 213 aprobadas, sin fallos ni omisiones, un aviso Starlette/httpx. Cuotas incluidas disponibles, AppuBot inactivo.
- [x] ASTRA creó feature/jobbot-3.1 desde 854831d con árbol limpio por autorización expresa de Alaska. H1 contrato SOL aprobado. NEON continúa investigación en paralelo.
- Registro histórico · H2 SOL seguimiento SQLite, migración sintética, identidad y clasificación configurable explicable. Verificar reinicio y duplicados. Único escritor de backend y tests test_backend31*.
- Registro histórico · H3 HELIUM búsqueda unificada, inicio, filtros, seguimiento y preparación de CV. Único escritor web, plantillas, CLI y tests test_ui31*. Integrar recomendaciones de NEON al recibirlas. ASTRA revisa cambios y realiza commits.
- Contrato aditivo en src/jobbot. search.search conserva argumentos y respuesta, suma sort="date"|"score", q separada por comas en OR, cada item añade target_id estable, score 0–100 o None, reasons lista de dicts con criterion/status/detail, tracking dict. Empresas sin vacante separadas. db/tracking.py usa catálogo de search.paths()[1] por defecto y acepta Path opcional db_path como keyword. get_profile(), save_profile(data), list_tracking(), history(target_id), save_tracking(target_id, data) devuelven dict, dict, lista de dicts, lista de dicts, dict respectivamente. Validación ValueError, conflicto RuntimeError. Lectura sin efectos secundarios.
- Perfil city, roles, skills, experience_months, shifts, modalities, availability, channels, weights (listas salvo city, meses y diccionario de pesos). Seguimiento target_id, kind (vinculada/espontanea), employer, role, state (nueva/revisada/guardada/por_preparar/postulada/entrevista/rechazada/contratada/archivada), favorite, notes, applied_on, reminder, next_action, channel, cv, version. Fechas ISO. Alta manual con target_id vacío. Escritura parcial con operation_id único y version para edición. Historial con state y created_at. Preparar jamás registra envío.
- Registro histórico · H4 SOL y HELIUM integración y correcciones por componente. Conservar resultados al fallar una fuente, gestión CIT y terminal.
- Registro histórico · H5 CARBON auditoría independiente y regresiones. LUNA documentación y 14 pasos en navegador con datos sintéticos en escritorio y móvil, PDF, historial y persistencia. ASTRA revisa pruebas, capturas y commits. OPUS y SONNET en reserva, máximo una consulta cada uno.

### Integración de producto
- [x] H1 NEON entregó referencias y análisis regional. ASTRA prioriza Inicio con recordatorios vencidos o de hoy, vacantes nuevas compatibles, preparaciones retomables y estado de fuentes. Mantener accesos a guardadas, postulaciones, CV y configuración. Reutilizar Jinja, SQLite y Typst. Sin copiar código externo.
- Registro histórico · H4 ASTRA al integrar, alinear versión de paquete, instalación editable y lanzador. Revisar navegación móvil, fechas locales y motivos sin evidencia. Las 213 pruebas previas corresponden únicamente a 3.0.1.
- Registro histórico · H5 LUNA preparar primero un escenario sintético reproducible para lanzamiento, CIT, ATICMA, perfil y PDF. Ejecutar aceptación después de integrar H2 y H3.
- [ ] P2 Evaluar EmpleoMdP y La Capital sólo tras validar accesibilidad y condiciones. Las frecuencias, tarifas y viabilidad comercial de referencias de NEON quedan sin confirmar.
- Registro histórico · H5 LUNA preparó el escenario aislado. ASTRA detectó que el generador guarda catalogo-search.sqlite y search.paths() abre jobbot-search.sqlite. Corregir usando la ruta del servicio y comprobar ambos puestos desde search.search tras el fallo simulado. Aceptación en navegador pendiente de H4.

### H4 · Integración local 3.1.0
- [x] SOL H2 integrado en 661613f. Informó 50 pruebas sintéticas exitosas. OCR limitado a un aviso por imagen.
- [x] HELIUM H3 integrado en 55c9c3e. Informó corridas parciales de 90 y 33 pruebas con solapamiento.
- [x] ASTRA alineó versión de paquete, instalación editable y lanzador sin trabajadores. sh -n correcto. El lanzador indica /inicio y mantiene /buscar. Inicio usa localidad editable, separa entrevistas y novedades, cuenta recordatorios sin truncar, excluye vencidas, bloqueadas y gestiones cerradas de recomendaciones. Regresión focalizada de Inicio aprobada.
- Registro histórico · H5 CARBON validar suite, migraciones, integridad y paridad. LUNA validar escenario corregido y 14 pasos en escritorio y móvil con PDF real, capturas y reinicio. ASTRA revisará hallazgos para completar H4. Sin liberación ni publicación.
- [x] H5 preparación LUNA corregida y revisada por ASTRA. El comando generado acepta rutas con espacios y se detiene si falla el cambio de directorio. sh -n y verify_scenario.py pasaron con entorno temporal aislado. Caja CIT y Reposición Web visibles tras fallo, filtros correctos, caché jobbot-search.sqlite conservada, ATICMA empresa sin aviso y cero intentos o borradores CIT.
- Registro histórico · H5 esperar resultados independientes de CARBON y LUNA ya asignados, revisar evidencia de navegador, PDF y reinicios antes de cerrar.

### H5 · Primera auditoría del código 8b86ac5
- [x] CARBON informó 230 aprobadas con OCR, sin omisiones ni fallos. SQLite, migración, recuperación, paridad con entorno exportado y cero envíos comprobados. LUNA verificó escritorio, PDF directo y reinicio hasta por_preparar.
- Registro histórico · aceptación por pérdida de datos al guardar parcialmente. HELIUM corregir formularios, alta espontánea emp-, localidad predeterminada y visor PDF. SOL distinguir catálogo sin inicializar de fallo real.
- Registro histórico · ASTRA revisar parches y pedir a CARBON regresiones focalizadas. LUNA debe probar estado postulada con fecha y canal sintéticos y reinicio, comprobar visor y completar móvil si es posible. Emulación nativa ausente en primera pasada.

### H5 · Segunda pasada
- [x] SOL corrigió lectura sin catálogo (10 pruebas focalizadas informadas). HELIUM corrigió actualización parcial, empresa espontánea, ciudad y visor PDF (12 pruebas informadas).
- [x] ASTRA restringió cambios rápidos en Guardadas a guardada/por_preparar, conservó notas multilínea y distinguió descarga por Content-Disposition. Dos regresiones focalizadas aprobadas con segunda línea, favorita postulada y descargar=yes.
- Registro histórico · CARBON comprobar hallazgos y suite integrada tras cambios. LUNA verificar en navegador PDF incrustado y registro postulada con persistencia, capturas y móvil si está disponible. ASTRA revisar resultados antes de aprobar.

### H5 · Revisión de 42b1a00 y corrección bdeab59
- [x] CARBON informó 241 pruebas con OCR sin omisiones ni fallos en 42b1a00. LUNA confirmó en escritorio PDF incrustado, favorita postulada, historial y persistencia tras reinicio con cero intentos y borradores. Guardadas permite editar desde detalle. Evidencia en tests/acceptance31/.
- [x] ASTRA reprodujo rechazo de CRLF y CR y discrepancia de localidad en Inicio. Normalización sólo para notas del formulario, ciudad del perfil aplicada a Inicio y regla móvil de una columna desbloqueada al quitar estilo en línea. Pasaron 14 pruebas de interfaz y luego dos focalizadas de Inicio tras ajustar CSS.
- Registro histórico · CARBON revalidar notas y localidad, suite final. LUNA comprobar notas multilínea en navegador y persistencia tras reinicio.
- Registro histórico · aceptación móvil sin emulación disponible. No relajar protecciones de marcos. ASTRA consolidar evidencias y documentar límites.

### Estado vigente · 27/12/2026
- [x] H2 a H4 integrados. H5 aprobado en escritorio sobre código bdeab59. CARBON informó 243 pruebas aprobadas con OCR español, ninguna fallida ni omitida y una advertencia de Starlette/httpx.
- [x] ASTRA revisó el código de localidad y normalización de notas, el informe de LUNA y la captura h53-crlf-buscar-reinicio.png. Tras el reinicio se ven las dos líneas editadas, cuatro eventos, favorita, Postulada, fecha, canal, CV, recordatorio y próxima acción. SQLite íntegro y cero intentos o borradores CIT según LUNA. Sin publicación.
- [ ] BLOQUEADA H5 móvil. Faltan los 14 pasos a 360 px cuando haya emulación nativa en el navegador integrado. Mantener protecciones de marcos y usar sólo el escenario sintético.

## JobBot 3.1.1 · 27/12/2026 · Finish Together
- [x] Rama local feature/jobbot-3.1.1 desde 3d4ace2 con árbol limpio. Sin publicación, gastos, datos personales, red externa, trabajadores ni envíos. Sólo escenarios sintéticos aislados.
- [x] Investigación previa al código. LUNA documenta el recorrido 3.1 y prepara escenarios. NEON define jerarquía y navegación. ASTRA revisa personalmente en navegador. Falta localizar la captura de Alaska.
- [x] Una intervención de SONNET 5.5 sobre capturas, hasta cinco recomendaciones en 400 palabras, previa verificación de cuota incluida. OPUS en reserva.
- [x] HELIUM unifica plantillas y componentes. SOL mantiene rutas, estados y formularios. Inicio, Explorar, Guardadas, Postulaciones, Mis CV y Configuración. Mantener identidad, funciones y confirmación humana. Sin ampliar producto.
- [ ] EN CURSO CARBON audita regresiones, integridad y seguridad. LUNA compara capturas y recorridos. ASTRA integra y revisa visualmente. Matriz 1920×1080, 1366×768, 390×844 y 360×800 con 0, 2, 20 y 100 vacantes, textos largos, datos incompletos y varias fuentes. Documentar límites sin dar por aprobadas vistas sin verificar.
- [x] ASTRA reprodujo los cuatro conteos, verificó las capturas y recorrió las secciones en Browser a 1280×720 con 20 vacantes. Postulaciones abre la bandeja antigua. Se adopta la propuesta de NEON de seis destinos con seguimiento como vista principal de Postulaciones. Conservar rutas CIT y controles de confirmación.
- [ ] BLOQUEADA Medición nativa en las cuatro resoluciones, sólo disponible 1280×720. Falta captura original de Alaska. La preparación local muestra el visor PDF, pero la previa de correo CIT requiere completar el perfil sintético antes de verificarla. Sin envíos.
- [x] Consulta única de SONNET cerrada. Adoptamos las cinco prioridades de diseño. La respuesta excedió el límite de 400 palabras. Sin segunda consulta.
- [x] Integrar ficha desplegable compartida de Inicio y Explorar para mantener criterios de búsqueda y contexto. Postulaciones abre /seguimiento y agrupa los canales e historial. SOL prepara datos y filtros, HELIUM las vistas. ASTRA revisará antes de confirmar cambios.
- [x] ASTRA verificó la integración parcial tras el corte de SOL. Pasaron las 17 pruebas nuevas de rutas y vistas. Cuota incluida restablecida.
- [x] Corregir discrepancias entre el formulario real de Guardar y la versión probada, el conteo de activas y su destino, los enlaces duplicados y los diagnósticos en Inicio. Luego auditoría y revisión visual.
- [x] ASTRA integró 3.1.1, alineó versión y lanzador y agregó confirmación visible de guardado en Inicio y Explorar con regresión. 266 pruebas aprobadas con OCR, sin omisiones, un aviso Starlette. Falta aceptación visual.
- [x] CARBON completó la auditoría funcional. ASTRA corrigió la fecha y modalidad consolidadas, la edición explícita desde Por preparar y los atajos CIT. Se conserva el formulario ante errores de almacenamiento del perfil. Suite completa con OCR español e inglés, 275 aprobadas sin omisiones, una advertencia de Starlette.
- [ ] EN CURSO LUNA valida en navegador el código corregido y documenta las capturas posteriores. ASTRA revisará la experiencia final de forma independiente. Diferenciar medidas de maquetación y recorridos nativos.
- [x] ASTRA retomó el relevamiento de LUNA con demo aislada activa, confirmó guardado, edición, preparación, registro manual, persistencia y vista previa CIT sin confirmar. Corrigió jerarquía de acciones, título CIT, avisos y disposición móvil. 276 pruebas aprobadas, un aviso de Starlette. Cero intentos de envío y ninguna publicación.
- [x] ASTRA revisó las capturas comparativas y 252 medidas de maquetación en Browser en cuatro resoluciones con 0, 2, 20 y 100 vacantes. Sin desbordes del documento. Evidencia en tests/acceptance311/.
- [ ] BLOQUEADA Aceptación interactiva en los cuatro tamaños solicitados. Browser sólo permite 1280×720 en esta conversación. Las mediciones estáticas no cubren gestos ni teclado móvil. Falta la captura original de Alaska.

## JobBot 3.2 · 27/12/2026 · base d5ae7a4
- [ ] EN CURSO P0 CARBON identidad estable y compatibilidad con seguimiento previo. HELIUM extracción OCR y requisitos. LUNA diagnóstico de configuración de CV con datos sintéticos. SOL descarte reversible separado de archivar.
- [ ] BLOQUEADA Vinculación con archivos personales de otra instalación por alcance de acceso. Sin inspección ni copia de datos privados.
- [ ] AUTORIZADA Integración y pruebas sintéticas de corrección de títulos, recarga de fuentes, deshacer y restaurar sin perder historial. Distinguir datos inciertos de incompatibilidad.
- [ ] AUTORIZADA P1 perfil compartido y gestión de CV, elección persistente, lista y detalle con regreso al mismo lugar en móvil. Conservar identidad costera, reducir bordes, etiquetas y jerga.
- [ ] AUTORIZADA P2 evaluar OCR alternativo e importación PDF/DOCX. Motivos opcionales de descarte para más adelante.
- [x] ASTRA verificó las cuatro entregas iniciales, corrigió requisitos en texto plano y conectó el modelo de lectura CIT con búsqueda y ficha. Prueba de caché sintética con tres requisitos, horario, título corregido y puntaje omitido ante incertidumbre. 199 pruebas focalizadas aprobadas, una advertencia Starlette.
- [ ] EN CURSO SOL integra identidad y descarte en búsqueda y recarga. LUNA integra formularios web de descarte. ASTRA revisará integración, conciliación CIT y persistencia tras corregir y recargar. Sin reescribir el historial existente.
