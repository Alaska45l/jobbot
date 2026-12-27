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
