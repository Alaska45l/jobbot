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
