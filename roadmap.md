# Roadmap de JobBot

La medida de éxito es encontrar más oportunidades pertinentes con menos revisiones inútiles. Los envíos y la aceptación SMTP sirven para operar el flujo. La evaluación de efectividad debe basarse en postulaciones relevantes, respuestas y resultados voluntariamente registrados.

| Prioridad | Pendiente | Justificación y criterio de cierre |
| --- | --- | --- |
| P1 | Revisar intentos ambiguos y registrar resultados reales | Exponer un historial local con resolución fundada de cada intento y estado posterior. Probar reconciliación de una respuesta, un rechazo y un intento cuyo proveedor confirma que nunca aceptó el DATA. |
| P1 | Correlacionar CIT y catálogo | Identificar la misma búsqueda publicada en ambos recorridos sin bloquear avisos legítimamente distintos que compartan empresa o buzón. Validar con duplicados y avisos cercanos etiquetados. |
| P1 | Política de retención de datos locales | Retirar EML expirados y PDFs del histórico luego de un período elegible, conservando resultados y restricciones de idempotencia. Validar en una copia de datos con revisiones activas. |
| P2 | Medir precisión y cobertura en Mar del Plata | Armar un corpus anonimizado de texto de primera fuente, fechando localidad, estado, puesto y canal. Separar casos de ajuste y evaluación, estimar tasa de abstención y comparar fuentes por precisión y cobertura. |
| P2 | Priorizar portales de empleo de primera fuente | Registrar fecha de vigencia, canal pedido por el aviso y enlace legítimo a ATS. Empezar por enlaces oficiales observados, evaluar costos y ganancia sobre ATICMA y CIT antes de sumar dependencias. |
| P2 | Sincronización de directorios y correcciones de identidad | Incorporar una segunda fuente local con un contrato de entrada simple. Dar tratamiento explícito a empresas sin sitio y colisiones de nombre, y poder corregir dominios históricos salvando los vínculos. |
| P2 | Exportación y seguimiento local | Exportar resultados revisados en CSV, con opción de omitir destinatarios. Medir respuestas por perfil, fuente y canal usando una muestra suficiente y una ventana común. |
| P3 | Inspección de PDF y rendimiento continuo | Añadir muestras de composición de CV verificadas con dos extractores y medir bytes, CPU y latencia en corpus versionado. Evaluar una variante sin foto con lectores ATS concretos. |

[Hallazgos de auditoría](docs/AUDIT_REPORT.md) · [Arquitectura resultante](docs/ARCHITECTURE.md) · [Resultados reproducibles](docs/VALIDATION_REPORT.md)
