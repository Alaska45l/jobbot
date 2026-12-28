# JobBot | Dirección visual y revisión de interfaz

## Encargo para el agente

Usá la captura de la terminal como referencia de identidad y la web como inventario de funciones. La prioridad es encontrar una vacante, compararla con otras, revisar su origen y decidir qué hacer. Conservá también la búsqueda, las notas, los estados y el seguimiento. Si el encargo es revisar, entregá hallazgos antes de editar. Si incluye implementar, comprobá el resultado en el navegador.

## Lenguaje visual

Retrobrutalismo industrial minimalista. Buscamos la claridad de un instrumento de trabajo y el carácter del gato de JobBot. Estas reglas son propuestas para este producto. Las referencias externas ayudan a interpretarlas.

- **Estructura.** Fondo grafito continuo. Agrupá por alineación y proximidad. Usá una línea fina cuando haya que distinguir regiones independientes. Preferí esquinas rectas y rótulos breves integrados en el borde. Evitá encerrar cada dato en su propio rectángulo.
- **Tipografía.** Usá la mono del proyecto en rótulos, datos y controles. Alineá valores comparables en columnas y cifras a la derecha. Reservá mayúsculas para rótulos cortos. En descripciones largas priorizá lectura, interlineado y corte de palabras. Mantené legibles los textos secundarios aunque en la terminal sean tenues.
- **Color.** Base neutra. Naranja para la operación protagonista del contexto. Usá texto y un marcador de margen para la selección. Reservá las alertas para condiciones reales que requieran atención. Evitá que un mismo verde signifique al mismo tiempo enlace, guardado, selección y conexión. Verificá que cada estado se entienda también en escala de grises.
- **Personalidad.** Preservá la silueta pixelada del gato y sus ojos naranjas. Puede firmar la interfaz o acompañar un estado real con texto. Si hay actividad, puede acompañar el progreso. Si se desconoce, no inventes porcentajes ni simules trabajo. No agregues faros, paisajes, neón, scanlines, tornillos, perillas ni telemetría ficticia. Tampoco hace falta terminar cada título con un cursor.

## Primera revisión de Inicio

| Evidencia en la captura web | Cambio a probar | Cómo decidir |
| --- | --- | --- |
| Inicio aparece en navegación, ruta y banner. La ciudad aparece sobre el título y en el filtro. | Suprimir el banner turístico. Dejar ciudad editable en búsqueda y ubicación actual reconocible en la navegación. | ¿Se sabe dónde está uno y dónde está buscando? ¿Se ven más vacantes al abrir? |
| Cuatro tarjetas del mismo peso muestran ceros. | Agrupar los cuatro contadores en una línea con etiquetas y valores alineados. Conservar enlaces si existían. | ¿Se distingue cero de dato pendiente o fuente caída? |
| Hay un aviso arriba y una franja que solo dice «Aviso de fuentes». | Mostrar una sola advertencia con impacto concreto y acceso a diagnóstico. Si falta el motivo, indicarlo sin inventar la causa. | ¿Se entiende si los resultados pueden estar incompletos? |
| Cada fila repite cuatro botones. La ficha ya ocupa media pantalla. | Investigar primero qué hacen «Ver oportunidad», «Abrir ficha» y «Ver origen». Si coinciden, unificar. Si difieren, nombrar destinos. Probar título seleccionable y guardado rápido, con otras acciones accesibles desde la ficha. | ¿Se puede comparar, guardar, descartar, consultar el original y volver sin perder posición? |
| La ficha visible comienza por Localidad, sin que se vea el puesto. | Revisar recorte y scroll interno. Mantener identificable el título de la selección al cambiar de fila. | ¿Lista y ficha corresponden al mismo puesto incluso tras desplazar el panel? |

En escritorio, probar lista y ficha contiguas con una cabecera común. En móvil, abrir el detalle como vista propia con regreso a filtros, posición y foco previos. No depender de hover. Evitar que las barras fijas tapen contenido o foco.

## Prueba de criterio antes de aprobar

1. Capturá el mismo estado antes y después en escritorio y móvil, por ejemplo 1440 × 900 y 390 × 844. Usá datos de prueba sin información personal. Revisá también una anchura de 320 px.
2. Mirá la captura reducida. Anotá los tres elementos que primero atraen la vista. Si un adorno o acciones secundarias repetidas desplazan a la tarea, corregí la jerarquía.
3. Para cada recurso visual añadido indicá qué dato, acción, agrupación o rasgo propio de JobBot se perdería al retirarlo. Si solo depende de una palabra del contenido, probá cambiarla. Cambiar Mar del Plata por Córdoba debe actualizar los datos sin exigir otra ilustración.
4. Probá una lista poblada, cero resultados, carga, error parcial y un título largo. Navegá con teclado y tacto. Comprobá foco visible, contraste, zoom al 200 %, controles identificables y ausencia de desplazamiento horizontal accidental.
5. Devolvé por hallazgo la pantalla, la evidencia, el perjuicio para la tarea, el cambio mínimo y el resultado observado. Separá fallos funcionales de preferencias estéticas. Si no pudiste ver la interfaz renderizada, dejá pendiente la validación visual.

## Lecturas por función

- [Teenage Engineering · OP-1, Layout](https://teenage.engineering/guides/op-1/original/layout) — agrupación de controles y correspondencia entre color y función.
- [Nothing · Phone (3), Glyph Matrix](https://nothing.tech/products/phone-3) — señales compactas, notificaciones e identidad lúdica.
- [Impeccable](https://github.com/pbakaus/impeccable) — crítica de jerarquía y auditoría técnica. Si está disponible, usar critique y audit por separado. Aplicar las recomendaciones según el contexto de JobBot.
- [IBM Carbon · Data table](https://carbondesignsystem.com/components/data-table/usage/) — comparar filas y distribuir acciones.
- [Vercel · Web Interface Guidelines](https://vercel.com/design/guidelines) — revisar interacción, foco y móvil.

## Segunda iteración de refinamiento visual · Alaska, 28/12/2026 · 95296ea

Realizá una auditoría transversal del sistema visual de toda la aplicación. Evitá correcciones aisladas que únicamente resuelvan las capturas proporcionadas.

### Requisitos de implementación

1. Centralizá las dimensiones y propiedades visuales mediante design tokens.
2. Adoptá una escala de espaciado basada en múltiplos de 4 px.
3. Normalizá alturas, padding, alineación y tipografía de controles equivalentes.
4. Establecé dimensiones constantes para etiquetas de estado y compatibilidad dentro de cada categoría.
5. Garantizá dimensiones idénticas del indicador de puntuación para valores 0/100, 5/100, 54/100 y 100/100.
6. Implementá hover sobre la totalidad de cada fila, incluyendo sus acciones.
7. Diferenciá los estados default, hover, focus, selected, selected-hover y disabled.
8. Reestructurá el desglose de compatibilidad mediante columnas compartidas.
9. Adoptá una paleta grafito industrial más clara y neutra, validando contraste.
10. Recuperá la identidad instrumental de Teenage Engineering y la comunicación pixelada de Nothing.
11. Revisá todas las vistas que compartan componentes, incluyendo configuración, CV, seguimiento, postulaciones y búsqueda.

### Auditoría obligatoria

1. Aplicá los principios de Impeccable, Teenage Engineering OP-1, Nothing Glyph Matrix, IBM Carbon y Vercel Web Interface Guidelines.
2. Ejecutá una revisión visual independiente de quien implemente los cambios.

### Criterios de aceptación

1. Capturá comparativas antes y después.
2. Validá en 320, 390, 768, 1366 y 1920 px.
3. Probá interacción mediante ratón y teclado.
4. Verificá dimensiones mediante `getBoundingClientRect()`.
5. Probá textos largos, campos vacíos y puntuaciones extremas.
6. Verificá contraste WCAG AA.
7. Comprobá ausencia de regresiones funcionales.
8. Conservá las funcionalidades existentes.
9. No introduzcas decoración temática arbitraria.

Entregá un informe de cumplimiento individualizado por cada referencia de diseño, acompañado de evidencia visual. Incorporá pruebas de geometría y regresión visual al criterio de aceptación del equipo.

### Casos concretos de la auditoría

Probá fondo #232425, lateral #28292A, superficie #2E3031, hover #3B3E40, selección #46494B, campos #202122, separadores #505355, texto #EFECE7 y secundario #C5C8CA. Conservá inicialmente #FF783E. Ajustá según contraste medido. Verificá altura inicial de select y textarea, alineación y área del checkbox y columnas estado, criterio y descripción. Revisá capitalización sin alterar originales ni siglas, destinos de enlaces duplicados, espacio de ambas columnas, superficies anidadas, puntajes redundantes, ausencias repetidas y marca tipográfica con el gato original.
