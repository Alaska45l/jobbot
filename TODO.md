# JobBot · Pendientes compartidos

Cada casilla representa un caso. Conservá el ID al cambiar de versión. Para agregar uno, usá el próximo número libre y completá esta ficha.

> - [ ] JB-NNN · Tipo · Prioridad · Estado · Título
>   Fecha, versión y agente que lo detectó. Evidencia o hipótesis, cómo reproducirlo y qué resultado permitiría cerrarlo. Responsable al tomarlo.

## Segunda revisión autónoma

1. Contrastá los casos con la rama, los commits y el trabajo activo. Unificá duplicados conservando la evidencia.
2. Atendé los errores confirmados por prioridad dentro del alcance autorizado en [INVARIANT.md](INVARIANT.md). Anotá responsable y estado al empezar. Si falta algo, anotá qué desbloquea el caso y seguí con el siguiente.
3. Verificá las hipótesis antes de clasificarlas como errores. Evaluá las ideas por impacto y esfuerzo antes de incorporarlas al alcance.
4. Para cerrar, marcá la casilla y dejá fecha, decisión, commit o evidencia, prueba de regresión y revisión independiente cuando corresponda. Diferenciá pruebas sintéticas de validación real y anotá la cobertura pendiente.

## Errores confirmados

ASTRA · 29/12/2026 · 3.3.1 · Auditoría local de CIT sobre f19b582. Informe local en `.tmp/auditoria-real-FEckmPNN/informe.md`. Los totales describen esa muestra.

- [ ] JB-001 · P2 · Pendiente · CIT puntúa fragmentos de OCR como puestos.
  Al menos 5 de 47 títulos puntuados eran inválidos. Probar «contar con» y «a domicilio» aislados en `review_stored_title` y `_review_cit`. Deben quedar en revisión sin puntaje hasta identificar el puesto. Conservar origen, identidad, edición manual y oficios completos como «peluquera a domicilio».
- [ ] JB-002 · P2 · Pendiente · El plural altera la compatibilidad comercial.
  Con perfil predeterminado, cambiar sólo «vendedoras» por «vendedora» dio 23 y 54 puntos respectivamente. Revisar `_ROLE_TERMS` en `src/jobbot/ranking.py`. Exigir igual coincidencia positiva y puntaje para ambas formas, sin coincidencias parciales espurias.

## Validaciones pendientes

- [ ] JB-003 · Bloqueada · ASTRA · 29/12/2026 · 3.3.1 · Web y ATICMA sin registros locales. Cuando haya muestras reales autorizadas de ambas fuentes, verificar localidades, filtros explícitos, títulos genéricos y oficios con origen intacto. Registrar resultados por fuente.
- [ ] JB-004 · Bloqueada · ASTRA · 29/12/2026 · 3.3.1 · Comprobar zoom nativo al 200 % y tacto físico en un entorno compatible. Verificar lectura, acceso a controles y ausencia de superposiciones. Documentar cada modalidad por separado.

## Observaciones por comprobar

- [ ] JB-005 · ASTRA · 29/12/2026 · 3.3.1 · Posible republicación CIT. Un par entre 2.628 comparte título con fechas distintas y 86,36 % de similitud. Comprobar identidad con evidencia adicional antes de considerar una fusión.
- [ ] JB-006 · CARBON · 29/12/2026 · 6042277 · Probar rayas internas y «mayor» o «menor» en títulos genéricos frente a oficios genuinos. Documentar falsos positivos y negativos.
- [ ] JB-007 · CARBON · 29/12/2026 · 6042277 · Reproducir diferencias de mayúsculas entre catálogo y caché CIT con la misma referencia. Comprobar si el orden altera el título o la revisión OCR.

## Ideas de mejora

- [ ] JB-008 · ASTRA · 29/12/2026 · 3.3.1 · Evaluar cómo distinguir ubicación y vigencia desconocidas al filtrar. En CIT faltó localidad en 59 de 73 avisos y ninguno tenía vigencia confirmada. Medir cuántos avisos útiles se perderían al ocultarlos.

- [ ] JB-009 · Idea · Prioridad por definir · En evaluación · Home «Tengo 10 minutos» y crecimiento sostenible.
  29/12/2026 · 3.3.1 · Alaska y ASTRA. Responsable de evaluación propuesto para la segunda revisión — NEON.
  - **Hipótesis de producto.** Al abrir T.E.R.O, elegir cuánto tiempo hay hoy. Proponer hasta tres acciones explicadas y descartables, como revisar una vacante nueva, retomar un borrador o hacer seguimiento. Si no hay novedades, decirlo. Sin rachas, urgencia artificial ni envíos automáticos. Comparar tiempo y pasos hasta la primera acción útil frente al flujo actual, también en el primer uso.
  - **Escalabilidad.** Probar una segunda ciudad y una fuente adicional sin cambiar el Home. Reutilizar el catálogo local y actualizar sólo cambios por fuente. Medir latencia p95 de apertura, memoria, duplicados y costo de actualización con el volumen inicial y 10 veces ese volumen. Comprobar que una fuente caída no bloquee las demás y que se vea la última actualización.
  - **Modelo comercial a validar.** Mantener gratis la búsqueda, compatibilidad, postulación, seguimiento y exportación local. Evaluar licencias opcionales de instalación, capacitación y soporte para oficinas de empleo y universidades, con precio transparente y salida sin penalidad. Sin vender datos, dar acceso institucional a perfiles privados ni cobrar por visibilidad. Estimar costos de soporte y punto de equilibrio en pesos argentinos con fecha y supuestos explícitos.
  - **Cierre de evaluación.** Documentar comparación del prototipo, mediciones de escala, evidencia disponible de disposición a pagar y riesgos de privacidad. Decidir qué probar primero, postergar o descartar por impacto y esfuerzo. Separar estimaciones de resultados reales.

- [ ] JB-010 · Mejora · Después de los P2 · Implementación autorizada · Integrar avisos de portales de empleo.
  29/12/2026 · 3.3.1 · Alaska y ASTRA. ASTRA coordina la segunda revisión. Alaska autorizó probar e implementar las opciones viables.
  - **Punto de partida.** Computrabajo, ZonaJobs, Bumeran, Randstad y LinkedIn figuran en `PORTALES_EXCLUIDOS` de `src/jobbot/discovery.py`. Mantener separada la importación de avisos del descubrimiento de empresas para que el portal no aparezca como empleador.
  - **Investigación.** Identificar el proyecto de Inercia y comparar alternativas en GitHub por licencia, mantenimiento y cobertura argentina. Por portal, verificar API o feed oficial y alternativas no oficiales, incluido el scrapeo de avisos públicos cuando esté permitido. Documentar condiciones de reutilización comercial, límites y costos. Sin eludir controles, contratar servicios ni enviar postulaciones.
  - **Piloto.** Priorizar la fuente con más avisos útiles nuevos para Mar del Plata y menor costo de mantenimiento. Incorporar las fuentes viables al catálogo local. Repetir la misma consulta en una copia aislada y comparar con los avisos reales de origen. Medir cobertura, duplicados entre fuentes, vigencia, errores y tiempo de actualización. Probar que una fuente caída no bloquee las demás.
  - **Cierre.** Registrar por portal la vía probada, fecha, muestra real, resultados y decisión de integrar, postergar o descartar con motivo. Verificar puesto, empleador, localidad, enlace y atribución originales, filtros y puntaje en búsqueda. Exigir actualización sin duplicados, regresiones y revisión independiente. Registrar sólo evidencia sin datos personales. Separar pruebas sintéticas de validaciones reales pendientes.

## Guardia del 31/12/2026 · ASTRA · Sólo rama aislada

- [x] JB-014 y JB-015 · Jornada y vencimiento corregidos en cd59904. TITAN f7feda0f aprobó por revisión estática las correcciones de 23fa6465. SOL informó 73 pruebas dirigidas aprobadas.
- [x] JB-018 · TITAN 60e9504a reprodujo el defecto en cd59904 y aprobó 9048b47 con dos pruebas focalizadas. ASTRA cotejó la validación previa de ruta y las aserciones de perfil, estado e historial. Alcance local bajo raíz confiable. Quedan fuera la selección de espacio en la aplicación y la autorización multiusuario.
- [x] JB-017 · SOL 772e8c05 informó cuatro regresiones reproducidas en 9048b47 y 53 pruebas dirigidas aprobadas en c04a0d9. ASTRA cotejó la procedencia separada de jornada y vencimiento en Web y ATICMA y la lectura histórica con origen desconocido. TITAN 2f930c1c confirmó persistencia y lectura histórica sin escritura. SOL corrigió la pérdida de descripción JobPosting en 5f6bf7a y reportó 64 pruebas aprobadas. TITAN c16c9650 reprodujo seis fallos en c04a0d9 y seis éxitos en 5f6bf7a para ambas entradas Web y ATICMA. ASTRA cotejó las aserciones de inferencia y prioridad explícita. Aceptado sólo en la rama de guardia.
