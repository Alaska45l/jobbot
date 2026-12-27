# Resultado H5 LUNA · aceptación local 3.1

Fecha: 2026-12-27, zona Buenos Aires. Rama `feature/jobbot-3.1`, HEAD `8b86ac5`. Caso sintético: `/tmp/jobbot-acceptance31-browser-f86rZD`. Lanzador habitual, `HOME`/bases/TMPDIR temporales, `--sin-trabajadores`, bind sólo `127.0.0.1:18766`, dotenv desactivado y `sitecustomize.py` bloqueando DNS/conexión Python fuera de loopback.

## Recorrido

| Paso | Resultado |
|---|---|
| Inicio | Abrió `/inicio`; mostró dos vacantes locales y una empresa sin vacante. |
| Actualización | CIT dio error controlado y conservó caché; Web informó “Sin sitios configurados”; ATICMA importó el JSON local sin error. |
| Consulta múltiple | `caja, reposición` devolvió Caja/CIT y Reposición/Web. |
| Filtros | Web + Parcial + Batán redujo a Reposición. CIT + Completa + Mar del Plata mostró Caja. |
| Orden | Mayor compatibilidad ordenó Caja 54/100 antes de Reposición 36/100. |
| Motivos | Mostró puesto/localidad/jornada, y estados desconocidos cuando faltaba evidencia. Reposición en Batán quedó con localidad “Incompatible” frente al perfil de Mar del Plata. |
| Guardado y nota | Reposición quedó “Guardada”; se conservó una nota sintética. |
| Preparación | Se eligió `CV_Caja_Reposicion`, perfil configurado y sintético. La pantalla declara que no envía. |
| PDF | Endpoint Typst: HTTP 200, `application/pdf`, 23.261 bytes, 1 página. El visor PDF directo de Browser lo mostró. La incrustación dentro de `/preparar` mostró icono de archivo fallido en esa sesión. |
| Registro simulado | Se registró como “Por preparar (sin enviar)” con nota explícita de que no fue enviado; no se usó el estado “Postulada”. |
| Historial | Mostró dos eventos: guardada y por preparar. |
| Reinicio | Se detuvo el proceso, se confirmó puerto cerrado y se relanzó con el mismo caso; estado, perfil, nota e historial persistieron. |
| Móvil | No ejecutado: el perfil activo de Browser sólo tiene herramientas `core`; el perfil de emulación `mobile` figura disponible pero no está montado y no hay acción para activarlo en esta superficie. No lo sustituí con resize por JavaScript. |

## Integridad y límites

`PRAGMA integrity_check` respondió `ok` en `cit.sqlite`, `catalogo.sqlite` y `jobbot-search.sqlite`. `cit_attempts=0`, `cit_outbox=0`. El servidor se cerró al final. No hubo workers, publicaciones ni envíos. El guard de red rechazó resolución externa; CIT reflejó el fallo genérico, Web el estado sin sitios y ATICMA sólo leyó archivo local.

Hallazgo para revisión: la búsqueda muestra “Web y ATICMA sin lectura local. Revisá la base.” porque `catalogo.sqlite` del fixture sólo tiene tablas de seguimiento y no `empresas`, aunque ambas fuentes tienen datos en la caché pública y ATICMA aparece en el directorio. No impidió resultados; revisar si el aviso debe diferenciar base de catálogo ausente de caché pública válida.

Limitaciones: falta la pasada en viewport móvil. El PDF directo funciona; el fallo observado es sólo el iframe de vista previa en Browser y queda por reproducir en navegador estándar. No ejecuté suite completa ni acepto como verificados los 14 pasos visuales en móvil.

## Evidencia

Capturas PNG y copia del PDF sintético están en `evidence/`.


## Segunda aceptación H5 · 42b1a00 · vuelta de seguimiento

Fecha: 2026-12-27, Buenos Aires. Rama `feature/jobbot-3.1`, HEAD `42b1a00`. Caso sintético aislado `/tmp/jobbot-acceptance31-h52-5hTeWO`; reutilicé `launch-commands.txt` con el lanzador habitual, `HOME` y datos bajo `/tmp`, `PYTHON_DOTENV_DISABLED=1`, guard de red y sólo loopback `127.0.0.1:18766`. No se usaron trabajadores.

| Verificación corregida | Resultado observado |
|---|---|
| Mantener favorita y nota, recordatorio y próxima acción | Guardadas conservó ★ favorita, la nota de una línea, recordatorio `2026-12-30`, próxima acción «Revisar respuesta y confirmar disponibilidad» y CV `CV_Caja_Reposicion`. |
| Pasar a Por preparar | El detalle mostró estado Por preparar y añadió evento al historial, conservando campos anteriores. |
| Vista previa Typst incrustada | Tras reinicio, `/preparar` mostró el visor PDF incrustado con página renderizada del perfil sintético, estado configurado, y el mensaje explícito «Solo preparación local… nunca envía». |
| Estado Postulada simulado | Se guardó con fecha `2026-12-27`, canal `Correo`, sin hacer clic en enviar ni copiar/enviar borrador. El historial registró evento Postulada y fecha/canal. |
| Favorita postulada en Guardadas | Visible como ★, con estado Postulada y recordatorio, sin perder CV o nota. La tarjeta ofrece «Preparar CV» y «Notas / historial»; no tiene formulario de edición rápida incrustado. |
| Edición de nota | El detalle aceptó una nota sintética de una línea y creó otro evento Postulada. Esto fue edición del formulario de seguimiento, no una acción rápida en la tarjeta Guardadas. |
| Reinicio e historial | Detuve y relancé el lanzador sobre la misma base temporal. Volvieron estado Postulada, fecha/canal, favorita, CV, recordatorio, próxima acción, nota nueva e historial completo de seis eventos. |
| Estado de fuentes / posible corrupción | `/inicio` mostró el fallo simulado de CIT con caché conservada y «Web · Sin sitios configurados». No apareció aviso de base corrupta. Esos dos avisos describen las fuentes del fixture, no integridad SQLite. |
| Integridad y envíos | `PRAGMA integrity_check` dio `ok` en `cit.sqlite`, `catalogo.sqlite` y `jobbot-search.sqlite`; `cit_attempts=0`, `cit_outbox=0`. Puerto cerrado después de la aceptación. |

### Pendientes reproducibles / límites

- **Defecto reproducible:** guardar una nota multilínea desde el textarea de seguimiento mostró `Texto de seguimiento inválido.` (también falló en Guardadas). No cambió la versión/datos; el reintento con texto de una línea sí se guardó. Reproducir con una nota sintética que contenga un salto de línea y verificar aceptación/persistencia; no se atribuye causa sin traza adicional.
- **Edición rápida de nota postulada:** la fila favorita postulada aparece correctamente en Guardadas, pero la página sólo ofrece Preparar CV y Notas / historial; no muestra control de nota rápida. Pude editar en detalle. El paso de edición rápida, específicamente desde la tarjeta Guardadas ya postulada, queda sin verificar/no disponible en esa vista.
- **Móvil:** perfil `mobile` no está montado en Browser. Probé un iframe temporal de 360 px dentro del origen local; la superficie lo bloqueó con `SecurityError` al leer el contexto del marco y mostró página de error, así que no lo considero prueba adaptable ni prueba móvil. Falta viewport móvil real.

### Evidencia nueva

- `evidence/h52-postulada-reinicio.png` — detalle posterior al reinicio con seis eventos y campos conservados.
- `evidence/h52-guardadas-favorita-postulada.png` — favorita postulada presente en Guardadas.
- `evidence/h52-inicio-sin-falso-aviso.png` — estados de fuentes sin aviso de corrupción.
- `evidence/h52-preparar-pdf-incrustado.png` — vista Typst PDF real incrustada y protección sin envíos.

Esta sección reemplaza para el commit `42b1a00` las conclusiones anteriores de PDF incrustado fallido y ausencia de postulada/reinicio; conserva como pendiente el fallo de nota multilínea y la falta de viewport móvil.


## H5 · validación final de notas CRLF y edición rápida · `f30b03e`

Fecha: 2026-12-27, Buenos Aires. Browser integrado, lanzador habitual en loopback y caso sintético nuevo `/tmp/jobbot-acceptance31-h53-kuukmg`; se deshabilitó dotenv y `verify_scenario.py` pasó: Caja/CIT y Reposición/Web visibles tras fallo, filtros correctos, ATICMA local, rutas temporales y cero actividad CIT. El perfil móvil no está montado (sólo `core` activo), así que no repetí el marco 360 px bloqueado.

1. Desde Buscar guardé Reposición como Guardada y favorita. En el detalle envié una nota de dos líneas con salto CRLF desde el textarea: **guardó correctamente**, versión 2; ambas líneas aparecieron en el historial.
2. En el detalle pasé a Postulada con fecha `2026-12-27`, canal `Correo`, CV sintético `CV_Caja_Reposicion`, recordatorio `2026-12-30`, próxima acción y favorita.
3. Volví a Buscar, abrí la vacante favorita Postulada y edité la nota rápida con dos líneas distintas. La tarjeta siguió en Postulada/★. El detalle mostró ambas líneas, y el historial añadió el evento Postulada con la nota editada.
4. Reinicié el lanzador con el mismo `HOME` y base temporal. Tras abrir de nuevo el detalle, confirmé Postulada, fecha/canal, CV, recordatorio, próxima acción, favorita y las dos líneas editadas; el historial conservó cuatro eventos.

`PRAGMA integrity_check` respondió `ok` en catálogo, CIT y caché de búsqueda; `cit_attempts=0`, `cit_outbox=0`. Detuve el servicio y el puerto quedó cerrado. No ejecuté envíos, suite completa ni prueba móvil.

Evidencia nueva: `evidence/h53-crlf-buscar-reinicio.png` muestra campos y las dos líneas en el detalle después del reinicio. Esta pasada ya no reproduce el rechazo CRLF observado en la aceptación anterior; el defecto queda corregido en el navegador integrado para detalle y edición rápida desde Buscar.
