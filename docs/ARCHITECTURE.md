# Arquitectura de JobBot

JobBot conserva dos recorridos locales. El catálogo empresarial trabaja con empresas y contactos. CIT trabaja con avisos individuales, a menudo publicados como una imagen. Cada recorrido conserva su DB y sus propias reglas de vigencia e identidad. Comparten el catálogo de CV, la lista de exclusión SMTP y el transporte. CLI y Rich son las interfaces del catálogo. FastAPI y Jinja2 sirven la bandeja CIT en loopback.

```mermaid
flowchart LR
    D["DDGS / rubros"] --> Q["Cola acotada"]
    A["Archivo ATICMA"] --> E["Empresas y procedencia"]
    E --> Q
    Q --> H["HTTP público / robots.txt"]
    H --> S["Evidencia, scoring y perfiles"]
    S --> E
    E --> R["Vista CLI y borrador revisable"]
    C["Feed CIT / OCR"] --> B["Bandeja CIT local"]
    R --> V["Revisión y reserva en SQLite"]
    B --> V
    V --> T["SMTP TLS"]
    P["Perfil privado / Typst"] --> R
    P --> B
    E --> W["Enlace manual a WhatsApp"]
```

## Descubrimiento y señales

El orquestador en `core/orchestrator.py` usa una cola de tamaño fijo con workers bajo `TaskGroup`. Un fallo del grupo cancela a sus hermanos. Se reutilizan resultados recientes y se reintentan fallos de forma espaciada. HTTP usa un límite por solicitud, por sitio, de redirecciones y de bytes. Los enlaces se ordenan por relevancia de empleo, contacto y descripción. Se comprueba la política `robots.txt` en el origen y la ruta, y se bloquean destinos no públicos. El crawler trabaja con documentos estáticos en el dominio canónico. Las operaciones bloqueantes y el evaluador se ejecutan fuera del loop.

`scoring/engine.py` combina cinco dimensiones. Los pesos son una regla de prioridad explícita, pendiente de calibración sobre un corpus real. `evidencia_scraping` registra URLs canónicas, dimensiones, contacto y confianza, menciones locales, vacantes y perfil. La selección del CV prioriza un puesto explícito inequívoco, y admite abstenerse. Los perfiles sectoriales representan postulaciones espontáneas que la persona puede revisar.

| Dimensión | Puntos | Evidencia |
| --- | --- | --- |
| Calidad del contacto | 0–35 | Mejor buzón por pertinencia y procedencia. Varias direcciones no suman. |
| Localidad | 0 o 15 | Mención visible de Mar del Plata, el partido o un CPA de la zona. |
| Actividad | 0 o 10 | Vocabulario sectorial o contenido visible de actividad. |
| Oportunidad | 0, 8 o 25 | Sección laboral general o aviso textual/estructurado. |
| Compatibilidad | 0, 5 o 15 | Coincidencia única por puesto o evidencia sectorial suficiente. |

El score admite penalizaciones conservadoras para sitios personales y HTTP sin TLS. Una mención de ciudad puede pertenecer a un cliente o una nota institucional. Un perfil compatible por reglas describe el puesto observado y un CV de catálogo disponible para revisión. El estado de autorización es independiente.

## Persistencia y comunicaciones

SQLite guarda el análisis y los contactos de una empresa en la misma transacción. El catálogo mantiene el esquema histórico y añade estado de scraping, origen y evidencia. El importador ATICMA transforma su archivo de socios al catálogo común, donde la actualización del directorio respeta las decisiones web vigentes. CIT conserva el texto OCR, los avisos, sus relaciones con publicaciones y la revisión local.

Cada EML del catálogo tiene remitente, destinatario, versión del análisis, perfil, asunto, `Message-ID`, bytes exactos y token de revisión. Al confirmar, una transacción corta comprueba vigencia, exclusión, cambios de evidencia, cooldown e intentos en curso. Al cerrar esa transacción, SMTP puede empezar. La reserva persistida permite distinguir un intento interrumpido de una postulación que aún puede confirmarse. La conexión SMTP se hace fuera de la transacción de escritura.

| Estado | Evidencia |
| --- | --- |
| Borrador | EML/PDF preparados para revisión. |
| Enviando | SQLite reservó el intento antes de activar el transporte. |
| Aceptado | SMTP devolvió una aceptación final después de DATA. |
| Temporal / rechazado | Una fase identificable recibió un error temporal o permanente. |
| Incierto | El transporte pudo transmitir DATA sin una respuesta concluyente, o el proceso se interrumpió con una reserva activa. |
| Obsoleto | Cambió la revisión o venció su autorización. |

JobBot usa TLS implícito para el puerto 465 y STARTTLS en conexiones SMTP de otros puertos. La validez del certificado se verifica. Los intentos ambiguos quedan bloqueados. Se conserva el historial histórico SMTP y de WhatsApp, cuya semántica original era menos precisa. En CIT, el despacho vuelve a comprobar el aviso, su canal, el perfil autorizado y la lista de exclusión. Los enlaces de WhatsApp no crean estados SMTP. Una aceptación SMTP no aporta por sí sola evidencia de entrega al buzón. [RFC 5321](https://www.rfc-editor.org/rfc/rfc5321.html)

## Límites y datos

- Contenido HTTP, feeds, imágenes OCR, archivos de directorio y datos de configuración se validan como entradas externas. Viajar a sitios o ATS ajenos al dominio del scrape general requiere revisión humana. El OCR tiene límites de formato, píxeles, tiempo y origen.
- Credenciales SMTP provienen del entorno o `.env`. La información del candidato se carga de un JSON local privado. Solo campos declarados alimentan el texto de Typst. Las señales del aviso pueden cambiar el orden de hechos existentes sin añadir experiencia.
- Las bases SQLite locales son independientes. Conservan historial al reiniciar. La identidad está basada en dominio/empresa en el catálogo y aviso en CIT. La comparación de postulaciones a través de ambas bases es un trabajo pendiente.
- Las copias y los archivos EML contienen datos personales. Conservá copias en carpetas privadas y eliminá archivos revisados que ya no necesites. El historial de Git previo a esta intervención aún contiene los artefactos retirados de la revisión actual.

## Migración desde 2.6

1. Cerrá JobBot. Hacé una copia de `jobbot.db` y `jobbot-cit.db` con el comando `.backup` de SQLite, en una carpeta privada. La primera ejecución del catálogo abre la migración en una transacción. Si aparece un error de integridad, preservá la copia y revisá el esquema antes de continuar.
2. Si usabas el catálogo embebido, exportalo desde el checkout anterior antes de actualizar. El siguiente bloque usa Python del entorno donde JobBot 2.6 ya está instalado. Crea un archivo nuevo y evita sobrescribir una configuración existente.

   ```bash
   umask 077
   mkdir -p .jobbot
   python - <<'PY'
   import json
   from dataclasses import asdict
   from pathlib import Path
   from jobbot.cv import profiles

   data = {
       "version": 1,
       "contacto": profiles.CONTACT,
       "perfiles": [asdict(profile) for profile in profiles.PROFILES.values()],
       "carnet_vence": profiles.CARNET_MANIPULACION_VENCE,
       "reporte_referencia": profiles.REPORTE_RESPONSABLE_REFERENCIA,
   }
   with Path(".jobbot/candidato.json").open("x", encoding="utf-8") as out:
       json.dump(data, out, ensure_ascii=False, indent=2, default=lambda date: date.isoformat())
   PY
   ```

3. Confirmá los permisos y los PDF con `python -m jobbot.cv.preview`. Si el directorio legado tenía una foto, mantené una copia privada y configurá `JOBBOT_CANDIDATE_PHOTO` o colocala en `cvs/perfil.webp`.
4. Revisá el catálogo con `--mail --dry-run`. Una decisión histórica sin evidencia nueva necesita `--scrape --forzar-rescraping` para volver a ser elegible. Las antiguas claves de dominio truncadas por el limpiador previo requieren reconciliación manual con el historial asociado.
