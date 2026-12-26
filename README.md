# JobBot 3.0

Descubrimiento y revisión de oportunidades laborales en Mar del Plata. JobBot analiza sitios públicos, directorios empresariales y avisos del CIT con reglas locales. Permite revisar la procedencia, elegir un CV y confirmar una postulación individual. SQLite guarda el trabajo y Typst genera los documentos en el equipo.

![Mascota JobBot y estética del tablero](docs/assets/jobbot-tui.png)

## Abrir el buscador en Linux

Desde la carpeta del proyecto, ejecutá `sh iniciar-buscador.sh`. La primera vez instala las dependencias en `.venv`. Abrí [el centro de mando](http://127.0.0.1:8766/buscar) y pulsá **Actualizar fuentes** para consultar avisos públicos recientes del CIT. Para leer imágenes instalá Tesseract con español e inglés. La consulta de fuentes es manual y el buscador no pone en marcha envíos. Una instalación nueva empieza vacía.

Para trabajar con el catálogo existente, exportá `JOBBOT_DB_PATH` y `CIT_DB_PATH` con rutas absolutas antes de iniciar. El buscador no lee `.env`. Usá `JOBBOT_SEARCH_SOURCES="" sh iniciar-buscador.sh` para deshabilitar la actualización. Consultá [Búsqueda unificada](BUSQUEDA.md) para Web y ATICMA.

Desde la misma carpeta podés repetir la búsqueda en la terminal.

```sh
.venv/bin/jobbot search "caja, reposición o atención al cliente" --ocultar-vencidas
```

## Instalación

Se requiere Python 3.11 o posterior con SQLite 3.37 o posterior. Instalá Typst para compilar CV e IBM Plex Sans para reproducir la tipografía. La integración CIT también necesita Tesseract con los idiomas `spa` y `eng`. Poppler permite ejecutar las comprobaciones de PDF.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade 'pip>=26.2'
python -m pip install -c constraints.txt -e '.[cit,dev]'
jobbot --help
```

Para usar solo el catálogo empresarial, instalá `-e .` con el mismo archivo de restricciones. Ejecutá los comandos desde el directorio donde guardás tus datos o configurá rutas explícitas en un `.env` privado.

## Descubrir y revisar

```bash
jobbot --dork-scrape --rubros-file rubros.txt --concurrencia 2
jobbot --mail --min-score 55 --limite 10
jobbot --mail --empresa 42 --dry-run --sin-tui
```

| Comando | Comportamiento |
| --- | --- |
| `--dork` | Busca semillas para Mar del Plata mediante DDGS. Guarda dominio y URL de origen. |
| `--scrape` | Consulta empresas pendientes por HTTP y registra evidencia y fallos. `--forzar-rescraping` adelanta la revisión. |
| `--dork-scrape` | Ejecuta ambas fases con concurrencia y cola acotadas. |
| `--auto` | Actualiza el catálogo periódicamente. Con `--dry-run` simula un solo ciclo. |
| `--mail` | Lista candidatas y permite revisar o confirmar una empresa individual. |
| `--aticma --aticma-file socios.json` | Importa y enriquece empresas del directorio. También admite Markdown con un único bloque JSON, o la variable `ATICMA_FILE`. |
| `--wa` | Muestra enlaces para revisión humana de consultas laborales. Abrir el enlace y enviar el texto son acciones de la persona. |
| `--cit-sync`, `--cit-serve` | Sincronizan avisos CIT y ofrecen una bandeja de revisión en `http://127.0.0.1:8765`. |

Usá `--sin-tui` para leer resultados en una terminal estrecha o redirigir texto. Las simulaciones del catálogo usan una copia temporal de SQLite, y CIT simula en una base recién iniciada. Las fases de descubrimiento que se simulan pueden consultar fuentes públicas. Los resultados se descartan al finalizar.

### Datos del candidato

Creá `.jobbot/candidato.json`, con permisos `0600` en POSIX. Podés elegir otra ruta con `JOBBOT_CANDIDATE_FILE`. Podés configurar solo los perfiles que usás. El resto del catálogo genera CV de demostración con marca visible. Cada título y cada afirmación del CV deben corresponder con datos reales.

```json
{
  "version": 1,
  "contacto": {
    "nombre": "Tu nombre",
    "email": "candidato@example.test",
    "ubicacion": "Mar del Plata, Argentina"
  },
  "perfiles": [
    {"code": "CV_BackOffice", "title": "Back Office"}
  ]
}
```

Las entradas de `experience`, `education` y `projects` aceptan `name`, `period`, `detail`, `points` y `url`. Cada perfil puede incluir `summary`, `skills`, `idiomas` y opciones de presentación. `contacto` admite también `telefono`, `portfolio` y `github`. Los enlaces de portfolio y GitHub se introducen como dominio y ruta, sin protocolo. Para un carnet vigente, declaralo con `food_handling: true` y `carnet_vence` en el documento raíz con formato `AAAA-MM-DD`. Para previsualizar el catálogo completo ejecutá `python -m jobbot.cv.preview --salida .jobbot/preview`.

Si actualizás una instalación anterior, exportá los datos de la revisión que usabas antes de reemplazarla. Los alias históricos de perfiles y los datos de SQLite se conservan. El [procedimiento de transición](docs/ARCHITECTURE.md#migración-desde-26) incluye un exportador para el catálogo anterior.

### Revisar y confirmar SMTP

Configurá las variables de [`.env.example`](.env.example) con tus credenciales SMTP. Los comandos de listado y simulación funcionan sin contraseña. Usá el ID mostrado al listar candidatas.

```bash
jobbot --mail --empresa 42
jobbot --mail --empresa 42 --enviar --confirmar TOKEN
```

El primer comando muestra el origen del contacto y la ruta al archivo EML preparado. Abrí el archivo para revisar el destinatario, el mensaje y el PDF. El segundo comando confirma esa revisión. Para una ficha ATICMA, el mismo flujo funciona con `--aticma` en lugar de `--mail`. JobBot exige evidencia reciente de un correo de RRHH observado en el dominio de la empresa. Un buzón de ventas, una dirección importada del directorio o un perfil sin confirmar quedan fuera del despacho general. Las exclusiones se administran con `--excluir-email DIRECCIÓN` y `--reincorporar-email DIRECCIÓN`.

El estado *aceptado* significa que el servidor SMTP asumió el mensaje. *Incierto* requiere comprobar el resultado con el proveedor antes de intentar otra comunicación. El historial anterior y la revisión en curso participan del bloqueo de duplicados.

### Directorio ATICMA

Ejemplo de archivo de importación. `empresa` identifica cada fila. Los demás campos son opcionales.

```json
[
  {
    "empresa": "Empresa de ejemplo",
    "sitio_web": "https://empresa.example",
    "ubicacion": "Mar del Plata",
    "descripcion": "Desarrollo de software"
  }
]
```

```bash
jobbot --aticma --aticma-file socios.json --dry-run
jobbot --aticma --aticma-file socios.json
```

Los registros sin dominio propio quedan en el catálogo con la evidencia aportada por el directorio. Los fallos de red se revisan más adelante. [Directorio de socios de ATICMA](https://www.aticma.org.ar/socios/)

### Avisos CIT

```bash
jobbot --cit-sync --dry-run
jobbot --cit-serve
```

La bandeja tiene revisión del texto extraído, canales publicados, selección de CV, descarte y confirmación. Los primeros avisos de una base nueva se consideran históricos. `--cit-auto` conserva la modalidad optativa para perfiles de `CIT_AUTO_PROFILES` que cumplan el filtro de confianza del CIT. Requiere SMTP y perfiles privados. La dirección de la bandeja siempre es local y puede cambiarse con `--cit-port`.

## Persistencia y diagnóstico

Las bases separadas del catálogo y CIT se pueden ubicar con `JOBBOT_DB_PATH` y `CIT_DB_PATH`. Usá una carpeta accesible únicamente por tu cuenta. Antes de copiar una base en uso, usá la API de backup de SQLite o cerrá JobBot y verificá sus archivos WAL. Versioná plantillas y código. Guardá los CV, el retrato, las bases, los borradores y las credenciales en almacenamiento privado.

- Si no aparece una empresa apta, consultá su ID, su evidencia y el motivo con `--mail --empresa ID --dry-run`. Empresas anteriores a la nueva clasificación requieren scraping reciente.
- Si el sitio usa JavaScript, CAPTCHA o acceso restringido, consultá su página de empleo de forma manual. El recolector realiza solicitudes HTTP públicas y acotadas.
- Si Typst falla, comprobá `typst --version`, la ruta de la foto y la validez de los datos privados.
- Si CIT falla al leer imágenes, comprobá ambos idiomas con `tesseract --list-langs`.

```bash
python -m pytest -q
python tests/evaluate_scoring.py
```

[Arquitectura](docs/ARCHITECTURE.md) · [Auditoría](docs/AUDIT_REPORT.md) · [Validación](docs/VALIDATION_REPORT.md) · [Roadmap](roadmap.md) · [Licencia](LICENSE)
