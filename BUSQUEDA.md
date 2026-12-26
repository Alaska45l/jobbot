# Buscar vacantes desde el equipo

Usá esta rama desde su raíz y un entorno virtual propio con Python 3.11 o superior. Para instalar por primera vez en un entorno nuevo con las dependencias de CIT y las pruebas locales, ejecutá lo siguiente.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -c constraints.txt -e '.[cit,dev]'
.venv/bin/jobbot search "caja, reposición o atención al cliente"
.venv/bin/jobbot search --serve
```

Abrí [el buscador local](http://127.0.0.1:8766/buscar). Ctrl+C cierra el servidor. El modo dedicado expone sólo la portada, la búsqueda y la actualización manual. No inicia trabajadores de entrega. El servidor anterior de CIT también ofrece la vista y conserva su ciclo de vida propio. Para trabajar sin esos procesos usá siempre `search --serve`.

## Consultar

La CLI y la web consultan las mismas bases locales en modo lectura. Los valores predeterminados son `jobbot.db` y `jobbot-cit.db`. Se pueden indicar con JOBBOT_DB_PATH y CIT_DB_PATH en el entorno, sin cargar .env. Un checkout vacío empieza sin resultados. No hay que copiar bases ni perfiles de otra rama.

```sh
jobbot search "caja, atención al cliente" --jornada Parcial
jobbot search soporte --canal Formulario --fuente ATICMA
jobbot search --antiguedad 7 --json
jobbot search --empresas --localidad ""
```

Los puestos son alternativas y los filtros se acumulan. Mar del Plata incluye avisos sin localidad marcada para permitir su revisión. Otra ciudad exige coincidencia. La antigüedad usa la publicación. La detección no acredita vigencia. La lista general conserva vencidos identificados. «Ocultar vencidas» o `--ocultar-vencidas` excluye sólo las marcadas como Vencida antes de paginar. Conserva las dudosas, las fechas ausentes y el directorio. Los indicadores de vacantes y empresas cuentan el catálogo completo. Resultados cuenta las coincidencias antes de paginar.

Abrí cada fila con Enter para ver la evidencia por origen. Cuando faltan perfiles o hay varios, la elección manual queda en esa vista hasta volver a navegar. No prepara documentos. La comparación de referencias ignora espacios alrededor de guiones internos y conserva los ceros iniciales. Las referencias ausentes o contradictorias no justifican fusionar puestos. Los registros antiguos con evidencia incompleta pueden requerir revisión. Empresas incluye entradas sin vacante explícita y no certifica que acepten postulaciones espontáneas.

## Actualizar con autorización

Con `jobbot search --serve` la actualización está apagada de inicio. El lanzador `sh iniciar-buscador.sh` habilita por defecto el botón para CIT, sin iniciar consultas por su cuenta. Elegí fuentes públicas con JOBBOT_SEARCH_SOURCES usando una lista separada por comas de cit,web,aticma. Exportá la configuración antes de iniciar el servidor o de ejecutar `jobbot search --actualizar`. Buscar nunca actualiza. El botón de actualización conserva la última consulta enviada.

* CIT lee el feed público reciente con su lector existente. Los avisos en imágenes pueden requerir las dependencias locales de OCR.
* Web lee JOBBOT_WEB_SITES, sitios públicos separados por comas. Sólo con JOBBOT_WEB_DISCOVERY=1 y Web habilitada se añade una búsqueda pública fija de empleo en Mar del Plata, de hasta cinco resultados antes de excluir portales. No envía el texto de la consulta ni toma sitios de la base personal.
* ATICMA requiere ATICMA_FILE con un directorio público JSON o Markdown con un bloque JSON. Consulta los sitios indicados. La importación manual sólo actualiza esa fuente.

Cada fuente reemplaza su propia copia cuando termina bien. Un error de sitio puede invalidar la actualización completa de esa fuente. Se conserva su copia anterior, se indica la fecha de la última lectura correcta y se sigue con las demás. La copia se guarda en jobbot-search.sqlite junto al catálogo. Contiene evidencia pública y debe quedar local. Para volver al modo de sólo lectura quitá JOBBOT_SEARCH_SOURCES y reiniciá. Para aislar la copia, detené el proceso y mové la caché con sus archivos auxiliares a un respaldo privado.

## Verificación y reversión

`python -m pytest -q tests/test_search.py` usa bases temporales, páginas y feeds ficticios. La prueba de descubrimiento sustituye la consulta externa. Ninguna prueba acredita disponibilidad actual de sitios.

## Integración 3.0.0

La búsqueda unificada de `6e01268` incorpora la bandeja de `2c0c805`. El modo `jobbot --cit-serve` incluye acceso a la búsqueda en `/buscar` y enlaces de vuelta a Avisos, Teléfono, Entregas presenciales, Historial y Descartados. Este modo sí inicia procesos de CIT. Para buscar sin procesos de envío usá el lanzador dedicado.

Para deshacer una prueba con el ZIP, detené el servidor y volvé a tu carpeta previa. Conservá tus bases y archivos privados. La caché de búsquedas se guarda junto a la base del catálogo. La búsqueda no migra las bases originales.
