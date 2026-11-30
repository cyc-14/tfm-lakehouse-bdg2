# Hito 7 — Indicadores Gold y comparativas

**Estado:** entradas Silver verificadas. Fórmulas y comparabilidad pendientes
de aprobación. **Responsabilidad:** Irantzu aprueba métricas y
comparabilidad; Carlos implementa los cálculos y la persistencia.
**Objetivos:** OE3, OE5. **Requisito técnico previo:** conciliación integrada
de [H06](hitos-6.md) superada.

## Finalidad

Obtener productos Gold acotados, con indicadores bien definidos para
estudiar tendencias y comparar de forma **condicionada** los establecimientos
ficticios. Se validará primero un único indicador antes de ampliarlo.

## Actividades incrementales

### Entradas verificadas

Las cuatro tablas corresponden a la misma instantánea Bronze y se leen
por versión Delta explícita. Las capturas contextuales y meteorológicas se
conservan como dependencias de las publicaciones enriquecidas.

| Producto | Publicación | Delta |
| --- | --- | --- |
| Eléctrica | `electrical-d1705071767240b383851a522caa1dee` | v0 · `d42f12d0-9dbb-410b-bdfe-552b02eb0edd` |
| IQR | `iqr-recovery-d1705071767240b383851a522caa1dee` | v0 · `3205c89c-e9ae-4de4-ad1e-55381f09d45c` |
| Contexto | `contextual-recovery-d1705071767240b383851a522caa1dee` | v0 · `c5509602-68d6-4a98-9b3a-6fdc1389c54e` |
| Meteorología | `weather-recovery-d1705071767240b383851a522caa1dee` | v0 · `1b987076-e3da-43b6-a8ab-faa7285034ef` |

La publicación científica de BDG2 documenta `raw/electricity.csv` como
energía acumulada en cada hora, en kWh. Sumar las lecturas finitas da
energía observada del periodo. La potencia media exige dividir la energía
por una duración justificada. La intensidad eléctrica por superficie se
expresa en kWh/m² por periodo. Evaluar eficiencia exige una referencia de
servicio o condiciones comparables. [Miller et al., Scientific Data](https://pmc.ncbi.nlm.nih.gov/articles/PMC7591488/)

Silver conserva 280.704 posiciones nominales de 2016–2017, con 280.352
lecturas finitas y 352 ausencias. IQR es elegible para los 16 edificios y
se usa como anotación. Los 16 edificios tienen superficie válida y
emplazamiento. Meteorología cubre el 99,90 % de las posiciones mediante
asociaciones exactas. La disponibilidad varía según la variable y el mes.
El calendario ofrece fecha y hora nominales. Trece edificios conservan
etiquetas de zona horaria sin recurso resuelto en el entorno verificado.

### Primer incremento Gold

1. Elegir la primera agregación de energía observada por edificio y
   periodo. Registrar horas previstas, horas observadas y ausencias.
2. Aprobar granularidad Gold, correspondencia de edificios, periodos,
   registros elegibles, denominadores y mínimo de cobertura. Mantener
   documentado el tratamiento de ceros, atípicos y periodos incompletos.
3. Implementar una agregación por periodo con recuento, cobertura prevista
   y observada, incidencias y versiones de origen.
4. Incorporar, si están justificados, totales diarios, mensuales y
   anuales, perfiles de energía por hora nominal e intensidad por
   superficie `sqm` positiva y verificada.
5. Documentar las limitaciones de comparación entre tipologías, periodos,
   zonas horarias y distintos niveles de información contextual.

Los diagnósticos de atípicos y de cobertura pueden acompañar cada
comparativa. Las relaciones con variables meteorológicas se plantean como
análisis descriptivo por sitio y periodo, con recuento de parejas
disponibles y un criterio explícito para los posibles códigos especiales.

## Entregables previstos

- Tablas o vistas Gold con esquema y granularidad definidos.
- Diccionario de indicadores: fórmula, unidad, periodo, denominador,
  tratamiento de ausencias y condiciones de validez.
- Pruebas de conciliación con datos sintéticos controlados; validación
  con BDG2 real únicamente mediante ejecuciones aprobadas.

## Criterios de aceptación

- [ ] Cada indicador tiene fórmula, unidad, denominador, periodo y
      limitaciones comprobables.
- [ ] Los periodos incompletos se identifican y las ausencias no se
      interpretan como consumo cero.
- [ ] Las superficies inválidas no generan intensidades numéricas.
- [ ] Se han probado casos con nulos, ceros, periodos incompletos,
      transiciones horarias y coberturas desiguales.
- [ ] Los resultados concilian con Silver y conservan las versiones de origen.
- [ ] No se confunde un mayor consumo o intensidad con una menor eficiencia
      demostrada sin contexto suficiente.

## Issues de GitHub propuestos

- `[H07] Aprobar fórmulas, unidades y denominadores de cobertura`
- `[H07] Implementar primera agregación Gold verificada`
- `[H07] Incorporar perfiles e intensidad por superficie justificables`
- `[H07] Conciliar indicadores y documentar comparabilidad`

## Límites y condición de avance

No incorporar ahorros económicos, emisiones, ocupación ni predicciones sin
datos y alcance aprobados. H08 requiere al menos un producto Gold válido.
