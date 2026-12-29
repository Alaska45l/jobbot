# T.E.R.O · JobBot 3.3 — entrega local del 29/12/2026

**Rama `feature/jobbot-3.3` · base `7da4309` · producto `cfe437b`.** La auditoría técnica cerró sus dos hallazgos. La validación visual cubre los anchos CSS indicados abajo. Quedan límites de accesibilidad y de entorno. No se publicó ni se enviaron postulaciones.

## Comparación visual

| Ancho | Antes, 7da4309 | Después, e3b2ad0 |
|---|---|---|
| 1366 px | [Panel anterior](.tmp/tero-neon-e3b2ad0/panel-antes-1366.png) | [Panel T.E.R.O](.tmp/tero-neon-e3b2ad0/e3b2ad0-panel-1366.png) |
| 390 px | [Panel anterior](.tmp/tero-neon-e3b2ad0/panel-antes-390.png) | [Panel T.E.R.O](.tmp/tero-neon-e3b2ad0/e3b2ad0-panel-390.png) |

En la vista reducida destacan el tero frente al sol, los tres indicadores y la lista de oportunidades. La escena identifica la marca sin depender de la ciudad. Los LED 5×7 distinguen el resumen diario y tienen texto accesible. Las barras permiten comparar afinidad y el marcador permite guardar sin abrir la ficha. El naranja señala la acción principal y el ámbar advierte datos incompletos.

[Panel actual](.tmp/tero-luna-cfe437b/inicio-1482.jpg) · [Ficha móvil](.tmp/tero-luna-cfe437b/completa-ficha-390.jpg) · [Guardadas vacías](.tmp/tero-luna-p3-e3b2ad0/luna-guardadas-vacias.png) · [A4 a 320 px](.tmp/tero-luna-228116a/movil/luna-a4-320-ajustado-visible.jpg) · [Revisión sin envío](.tmp/tero-luna-228116a/paginacion-cit/cit-revision-sin-confirmar.png)

## Guías y decisiones

Los archivos de interfaz citados están en `src/jobbot/cit/templates/`. Se cotejaron los dos duplicados de la referencia y el prompt. La captura de Alaska fija la composición y la guía vigente fija la identidad.

| Guía | Aplicación |
|---|---|
| README y TERO-Prompt | Una navegación compartida en shell.html y base.html. Se conservaron rutas y preferencias. |
| 01-Identidad | 6b38aed. Marca con tres puntos y tero como única mascota en shell.html e inicio.html. Seis SVG, cuatro fuentes y tres licencias idénticos al kit. |
| 02-Sistema-visual | shell.html y led_counter.html agrupan por función sobre grafito continuo. OP-1 orientó controles y color, Glyph Matrix la lectura de indicadores. |
| 03-Pantallas | f4dcbca. inicio.html, search.html y opportunity_card.html organizan filas según IBM Carbon. Guardadas y Seguimiento conservan etapas. curriculums.html, preparar.html, preview.html y whatsapp_review.html conservan edición, adjunto y revisión. Fuentes y Configuración mantienen diagnóstico y preferencias. |
| TERO-Referencia.html y captura final | inicio.html y search_web.py muestran cifras calculadas y hasta cinco oportunidades. Se conserva el puntaje sobre 100 y se distinguen cero, ausencia y parcialidad. Los controles disponibles dependen de las fuentes. Se omitieron pausa y notificaciones ficticias. |
| 04-Verificacion | NEON revisó jerarquía con criterios de Impeccable. LUNA comprobó geometría, foco y teclado según Vercel. CARBON auditó las rutas, el empaquetado y los recorridos F01–F09. |

## Hallazgos y revalidación

| Pantalla y evidencia | Efecto | Corrección y resultado |
|---|---|---|
| Panel móvil y escritorio, f4dcbca | Porcentaje partido, avisos repetidos y dos acciones dominantes | e3b2ad0 unió 90%, agrupó el aviso y subordinó Buscar. NEON confirmó la lectura a 320 y 390 px. |
| [Explorar con ficha](.tmp/tero-neon-e3b2ad0/e3b2ad0-explorar-ficha-1280.png) | Ubicación competía con afinidad y Preparar quedaba abajo | e3b2ad0 apiló ubicación en listas estrechas y elevó Preparar. Visible y enfocable a 1280 px. |
| [Editor anterior](.tmp/tero-luna-p3-e3b2ad0/revalidacion/README-LUNA-revalidacion-e3b2ad0.md) | El A4 compilado perdía el borde derecho | 228116a rasteriza por página con Poppler local. Hoja completa a 320, 390 y 1280 px. Paginación 1→2→1 y ajuste del visor comprobados. |
| [Favorita](.tmp/tero-luna-cfe437b/favorita-390-antes.png) | Una favorita nueva o revisada exigía dos clics | cfe437b prioriza Quitar. [Persistió al recargar](.tmp/tero-luna-cfe437b/favorita-390-despues-recarga.png) a 390 y 1366 px. Se conservaron notas, estado y filtro. |
| Preparar fuera del equipo local | El aviso del PDF usaba la marca anterior | cfe437b muestra T.E.R.O y mantiene la restricción de acceso al original. |

Decisión estética. El encabezado Afinidad queda sobre la cifra para facilitar la comparación vertical. Se conserva la barra a su izquierda.

## Evidencia y límites

- [LUNA en cfe437b](.tmp/tero-luna-cfe437b/README-LUNA-cfe437b.md) registró nueve vistas a 320, 360, 390, 768, 1024, 1482 y 1920 px CSS sin desborde horizontal de página. Las ocho vistas secundarias tienen capturas completas a 320, 390, 768 y 1920. Mis CV a 320 ocupa dos imágenes. [La serie a 1366](.tmp/tero-luna-p3-e3b2ad0/revalidacion/) es de e3b2ad0. Los marcos se observaron en un navegador de 1280 × 720.
- LUNA comprobó Tab, Mayús+Tab, Enter, Espacio y Escape. El foco volvió al menú o fila y se conservó el filtro. Guardadas pasó de 89 a 73 px por fila y conservó la densidad. No había diálogos en esas vistas. Se registraron títulos largos, listas vacías, fallo parcial y puntajes 0, 5, 54, 100 y ausente.
- [CARBON en 228116a](.tmp/tero-carbon-228116a/README-CARBON-228116a.md) ejecutó en copia aislada `pytest -q -rs -rw -p no:cacheprovider tests` y `python audit_p3_228116a.py`. [484 aprobadas](.tmp/tero-carbon-228116a/pytest-228116a.txt), un aviso de Starlette/httpx. 40 recursos empaquetados. Los 54 pares AA evaluados superaron los umbrales, con mínimos de 5,06 para texto y 3,46 para controles y foco.
- Seis entradas a Preparar coincidieron en aviso, canal, CV y destinatario. PDF original idéntico y revisión invalidada ante cambios o vencimiento. SMTP en memoria registró cero intentos antes de confirmar, uno después con adjunto idéntico y rechazo de repetición. WhatsApp conservó el mensaje y la indicación de adjuntar el CV sin abrir el chat.
- [CARBON en cfe437b](.tmp/tero-carbon-cfe437b/README-CARBON-cfe437b.md) revalidó únicamente los cuatro archivos afectados con `python revalidate_cfe437b.py` y pruebas dirigidas. [Diez aprobadas, 28 deseleccionadas, un aviso](.tmp/tero-carbon-cfe437b/pytest-dirigido-cfe437b.txt). SOL informó 28 dirigidas en otra ejecución. No se suman ni se atribuye la suite completa al último commit.
- Sin acreditar zoom nativo al 200 %, tacto físico, carga demorada ni marca sobre fondo claro a escala real. El visor sí respondió a su propio zoom. Una consulta preliminar fallida de LUNA careció de rutas de base explícitas. No se reportaron filas y no se pudo acreditar su aislamiento. Los ensayos posteriores fijaron rutas efímeras. Quedaron temporales sintéticos en /tmp por limpieza rechazada. La vista LAN existente quedó fuera del ensayo.
- Las licencias originales conservan CRLF. El paquete de prueba conserva la versión histórica 3.1.1. Las evidencias en .tmp son locales y se mantienen fuera del commit.

## Reversión y archivos

Para recuperar la interfaz anterior, extraer con `git archive 7da4309` el código en otra carpeta vacía y comprobarlo con bases sintéticas separadas. Mantener intactos el árbol actual, los CV, las bases y los respaldos. No se ejecutó una reversión ni se migraron datos reales.

Inventario de `git diff --name-only 7da4309 cfe437b`

- `pyproject.toml`
- `src/jobbot/cit/search_web.py`
- `src/jobbot/cit/site.py`
- `src/jobbot/cit/static/fonts/DMMono_400Regular.ttf`
- `src/jobbot/cit/static/fonts/IBMPlexSans_400Regular.ttf`
- `src/jobbot/cit/static/fonts/IBMPlexSans_700Bold.ttf`
- `src/jobbot/cit/static/fonts/SpaceGrotesk_700Bold.ttf`
- `src/jobbot/cit/static/fonts/dm-mono-OFL.txt`
- `src/jobbot/cit/static/fonts/ibm-plex-sans-OFL.txt`
- `src/jobbot/cit/static/fonts/space-grotesk-OFL.txt`
- `src/jobbot/cit/static/tero/isotipo-claro.svg`
- `src/jobbot/cit/static/tero/isotipo.svg`
- `src/jobbot/cit/static/tero/logo-claro.svg`
- `src/jobbot/cit/static/tero/logo-horizontal.svg`
- `src/jobbot/cit/static/tero/logo-monocromo.svg`
- `src/jobbot/cit/static/tero/tero-pixel.svg`
- `src/jobbot/cit/templates/base.html`
- `src/jobbot/cit/templates/configuracion.html`
- `src/jobbot/cit/templates/curriculums.html`
- `src/jobbot/cit/templates/fuentes.html`
- `src/jobbot/cit/templates/guardadas.html`
- `src/jobbot/cit/templates/inicio.html`
- `src/jobbot/cit/templates/led_counter.html`
- `src/jobbot/cit/templates/mascot.html`
- `src/jobbot/cit/templates/notice.html`
- `src/jobbot/cit/templates/opportunity_card.html`
- `src/jobbot/cit/templates/opportunity_detail.html`
- `src/jobbot/cit/templates/pdf_viewer.html`
- `src/jobbot/cit/templates/preparar.html`
- `src/jobbot/cit/templates/preview.html`
- `src/jobbot/cit/templates/search.html`
- `src/jobbot/cit/templates/seguimiento.html`
- `src/jobbot/cit/templates/seguimiento_detalle.html`
- `src/jobbot/cit/templates/shell.html`
- `src/jobbot/cit/templates/whatsapp_review.html`
- `src/jobbot/cit/web.py`
- `src/jobbot/cv/importer.py`
- `src/jobbot/search.py`
- `tests/test_cv_editor_p1b.py`
- `tests/test_design_refinement32.py`
- `tests/test_listdetail_startup32.py`
- `tests/test_preparar_smtp32.py`
- `tests/test_routes311.py`
- `tests/test_search.py`
- `tests/test_ui31.py`
- `tests/test_ux_overrides32.py`
- `tests/test_visual311.py`
