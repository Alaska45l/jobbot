# Validación de JobBot

Validación final realizada el 10 de diciembre de 2026. La línea base corresponde a `b04e894`. Se usaron Python 3.14.10, Typst 0.15.1, Poppler 26.11.0, IBM Plex Sans y los idiomas `spa` y `eng` de Tesseract. El entorno final se creó con las dependencias de `pyproject.toml` y `constraints.txt`, sin instalar Chromium ni Playwright.

## Línea base y resultado final

| Comprobación | Línea base | Resultado final |
| --- | --- | --- |
| Suite completa | 111 aprobadas en 12,62 s | 183 aprobadas en 10,42 s |
| Vacantes, 18 fixtures | 8 verdaderos positivos, 7 falsos positivos, 2 falsos negativos, 1 verdadero negativo | 10 verdaderos positivos, 0 falsos positivos, 0 falsos negativos, 8 verdaderos negativos |
| Precisión, recall y F1 | 0,5333 / 0,8000 / 0,6400 | 1,0000 / 1,0000 / 1,0000 |
| Perfil explícito correcto, incluida la abstención | 9 de 18 | 18 de 18 |
| Mediana por lote, extracción | 5,836 ms | 1,761 ms |
| Mediana por lote, scoring | 4,438 ms | 2,387 ms |
| Portada estática sin enlaces | 18 operaciones simuladas, incluida la lectura de robots, y 16 cuerpos HTTP 404 incorporados al análisis | 2 solicitudes simuladas, incluida robots, y 0 cuerpos HTTP 404 incorporados |
| Productor con cola llena y fallo de worker | Fallo simulado de Chromium dejó un productor pendiente | `TaskGroup` canceló el productor bloqueado |
| Avisos en dependencias instaladas | En el entorno original, pip-audit señaló siete paquetes, incluidos pip y setuptools | Cero avisos entre los 42 paquetes que pip-audit pudo cotejar en el entorno limpio. JobBot local quedó fuera de la consulta |

Los tiempos de pytest corresponden a suites y entornos de instalación distintos. Los microbenchmarks usan la mediana de cinco ejecuciones de 100 lotes, con los mismos 18 documentos y logging deshabilitado. El fixture HTTP emula respuestas controladas y mide operaciones, no tráfico real. En la variante anterior se acumularon 79,87 s de pausas programadas con semilla fija, frente a un intervalo de 0,25 s para las dos solicitudes nuevas de esta variante.

El corpus de clasificación es sintético y dirigido a regresiones conocidas. Incluye negocios multipropósito, invitaciones espontáneas, negaciones, texto oculto y ofertas estructuradas activas o vencidas. Los valores perfectos describen ese conjunto. La precisión, la cobertura y la efectividad laboral para un conjunto real de empresas siguen pendientes de medición.

## Validaciones ejecutadas

| Área | Validación aislada | Resultado |
| --- | --- | --- |
| Scraping y concurrencia | Transporte HTTP simulado, reglas robots por ruta y origen, respuesta interrumpida con socket local, cola llena, workers fijos, cancelación y reutilización del análisis | Estado parcial descartado y tareas cerradas. Se guardan procedencia y contactos con la evaluación. |
| ATICMA | Entradas válidas e inválidas, perfiles contradictorios, empresas sin dominio, importación repetida y catálogo temporal | Los registros incompletos no fuerzan envíos. El enriquecimiento permite abstenerse. |
| SQLite | Copias por API de backup del catálogo actual, base histórica y base CIT. Se aplicó la inicialización dos veces y se comprobó número de filas, `integrity_check` y `foreign_key_check` | 765 empresas, 1.804 contactos y 323 registros históricos en el catálogo. 1.340, 3.515 y 107 en el backup. 106 avisos CIT. Cada copia conservó sus filas, integridad `ok` y cero errores de FK. |
| Fallos de persistencia | Terminación abrupta de un subproceso con reserva confirmada y escritura abierta, escritura de contactos fallida y reservas competidoras | Se conservó la reserva, SQLite revirtió la escritura abierta y solo una reserva pudo proceder. |
| Comunicaciones | Transportes SMTP simulados, token de confirmación modificado, EML alterado, exclusión y resultados 2xx, 4xx, 5xx o inciertos | Se transmitieron únicamente los bytes esperados al doble de prueba. El bloqueo de duplicados persiste y las simulaciones no abren SMTP. |
| CIT | Avisos reales representados por fixtures, OCR local, perfiles por aviso, revisión manual, control de origen y auto optativo simulado | Las regresiones de clasificación, cola y bandeja pasaron con los modelos OCR instalados. |
| CV | 12 PDFs sintéticos con comprobación de enlace, texto y geometría, expiración de carnet y cancelación de Typst. Compilación local adicional de los 12 perfiles migrados, con inspección de texto y permisos | Textos extraíbles, enlaces y hechos declarados comprobados. Los 12 PDFs privados se generaron en directorio temporal. |
| CLI y Rich | Validación de argumentos y render de terminal. Smoke de `--help`, `--mail --dry-run`, `--wa --dry-run` y ATICMA con fixture sin dominio | Cero DB productivas creadas en el smoke. La revisión usa copia temporal y conserva la mascota. |
| Calidad estática y distribución | Pyright en `src`, Ruff reglas `E9,F`, `git diff --check`, `pip check`, pip-audit y wheel | Pyright 0 errores, 0 advertencias. Ruff pasó el conjunto indicado. Wheel construible, requisitos compatibles y referencias de imágenes del README resueltas. |

## Reproducción

```bash
python -m pip install -c constraints.txt -e '.[cit,dev]'
tesseract --list-langs
python -m pytest -q -rs
python tests/evaluate_scoring.py
ruff check --isolated --select E9,F src tests
pyright --pythonpath .venv/bin/python src
python -m pip check
```

Para comparar la clasificación, extraé solo el árbol `src` de `b04e894` en una carpeta privada aparte y ejecutá el mismo `tests/evaluate_scoring.py` con `PYTHONPATH` apuntando a ese árbol. Usá el mismo Python y los fixtures de esta revisión. Las pruebas de OCR pueden omitirse en instalaciones sin los modelos. La ejecución completa mencionada arriba configuró `TESSDATA_PREFIX` con los modelos locales.

## Alcance y límites

Se enviaron cero correos, mensajes de WhatsApp y postulaciones reales. Las pruebas de aceptación y desconexión SMTP usaron transportes sustitutos. Las fuentes públicas se consultaron para investigación documental. La evaluación de extracción y el recorrido de red usaron fixtures. Se comprobó que la versión final funciona sin la dependencia Chromium y se reprodujo su fallo mediante un doble en el código anterior.

No se midió entregabilidad real, tasa de respuesta, latencia en producción, uso máximo de memoria, cobertura geográfica ni compatibilidad con proveedores ATS concretos. El análisis de dependencias solo cubre versiones consultadas en la base pública de avisos. La resolución DNS depende del sistema operativo, y los sitios que renderizan el contenido mediante JavaScript requieren revisión manual. La deduplicación transversal entre avisos CIT y el catálogo y la reconciliación de intentos inciertos quedan en el [roadmap](../roadmap.md).
