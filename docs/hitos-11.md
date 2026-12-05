# Hito 11 — Validación funcional y analítica

**Estado:** validación técnica completada; cierre académico pendiente. **Responsabilidad:** Irantzu dirige la validación
analítica; Carlos revisa la trazabilidad y el funcionamiento del flujo.
**Objetivos:** OE4, OE5, OE7. **Requisitos previos:** resultados aceptados
de H08–H10.

## Resultado y registro complementario

El contraste independiente de la ejecución real aceptada abarcó 303.198
filas y 13.766.476 campos de las cuatro tablas Gold, 4.794 filas de quince
CSV de trazado y las entradas y afirmaciones del índice de once figuras.
La revisión ejecutó tres tareas representativas en condiciones internas.
El expediente privado `data/checks/analytical-validation/results-UbgDj2vj/`
conserva 53 controles PASS, un FAIL documental y un NOT VERIFIED académico.
Incluye el primer intento, sus dos defectos del procedimiento y el contraste
corregido. Estos estados históricos se conservan.

La reproducción histórica requiere la versión de la tabla de selección
anterior a la corrección. El expediente suplementario
`data/checks/analytical-validation/supplement-DGPLL69E/README.txt`
identifica la copia recuperada, su SHA-256 y el procedimiento explícito.
La tabla actual presenta cero diferencias de superficie con BDG2.

La tabla de selección de [H04](hitos-4.md) usa ahora las superficies del
CSV BDG2 fijado. Las tres siguen dentro del intervalo inclusivo de
3.500–6.000 m² y mantienen la cohorte aprobada. La memoria debe sustituir
5.824,9 por 5.842,9 m² para Dorthy, 5.885,3 por 5.885,2 m² para Wallace
y 4.188,8 por 4.188,6 m² para Danielle, y revisar las menciones y cálculos
derivados de esas superficies.

La figura anual usa `building_year.csv` para los valores y `buildings.csv`
para ordenar los edificios por energía del estudio. El índice aceptado cita
solo el primero. Ambos CSV se contrastaron. Esta nota complementa la
trazabilidad del portafolio aceptado. En publicaciones futuras, la corrección
mínima del catálogo consiste en añadir `buildings` a la lista de datasets
de `energia_anual_edificios`.

El cierre académico requiere la ratificación explícita de ambos autores de:

- La metodología analítica aplicada y la semántica temporal nominal.
- El tratamiento de atípicos IQR y la interpretación de cobertura e intensidad.
- Las asociaciones meteorológicas, sus criterios de elegibilidad y límites.
- Las tres tareas representativas de revisión interna y sus condiciones.
- El alcance experimental, la suspensión documentada y las limitaciones.
- Las tres superficies corregidas y sus correcciones en la memoria.
- La nota de trazabilidad de la figura anual.

La corrección documental en el repositorio y esta nota resuelven los dos
aspectos locales identificados. La memoria y la ratificación conjunta siguen
pendientes. La evaluación interna no acredita satisfacción de usuarios.

## Finalidad

Verificar de manera independiente el significado y la utilidad de los
conjuntos analíticos, así como valorar si permiten completar tareas
representativas dentro del escenario hotelero expresamente simulado.

## Actividades incrementales

1. Definir cálculos de referencia independientes para edificios y periodos
   seleccionados, revisando nulos, anomalías y reglas de cobertura.
2. Comprobar conciliación entre Bronze, Silver y Gold, describiendo
   discrepancias, casos no resueltos y condiciones de validez.
3. Preparar una evaluación breve basada en tareas: participantes o roles,
   instrucciones, criterios de éxito y método de observación. Distinguir
   una revisión interna de un estudio con usuarios externos.
4. Ejecutar el protocolo aprobado, registrar hallazgos reales y proponer
   correcciones acotadas para defectos respaldados por evidencias.
5. Revisar que las conclusiones de la memoria no excedan los edificios,
   variables y periodos efectivamente analizados.

## Entregables previstos

- Matriz de validación vinculada a indicadores Gold y tareas evaluadas.
- Comprobaciones analíticas, incidencias y resultados de tareas, con el
  método y el alcance de la evaluación identificados.
- Limitaciones sobre simulación, heterogeneidad de edificios, cobertura
  meteorológica y ausencia de datos operativos o de ocupación.

## Criterios de aceptación

- [ ] Al menos un resultado analítico representativo se ha contrastado
      de forma independiente con fuentes y fórmulas trazables.
- [ ] Se explica el efecto de incidencias de calidad, indicadores y
      exclusiones sobre los resultados.
- [ ] Cada evaluación de tareas identifica quién la realizó, cómo y
      bajo qué condiciones; no se atribuye satisfacción a usuarios no
      evaluados.
- [ ] No se equiparan edificios de alojamiento o residenciales con
      hoteles reales sin una justificación documental válida.
- [ ] Los errores detectados se corrigen con pruebas de regresión o se
      documentan como limitaciones aceptadas por ambos autores.

## Issues de GitHub propuestos

- `[H11] Contrastar de manera independiente indicadores energéticos`
- `[H11] Auditar decisiones de calidad y comparabilidad`
- `[H11] Evaluar tareas representativas de consulta y análisis`
- `[H11] Conciliar resultados con objetivos y límites del TFM`

## Límites y condición de avance

Si participan personas externas, deberán respetarse los requisitos
académicos y de privacidad aplicables. Una revisión interna se describirá
como tal. No afirmar ahorros reales ni conclusiones representativas del
sector hotelero. H12 requiere una validación revisada y documentada.
