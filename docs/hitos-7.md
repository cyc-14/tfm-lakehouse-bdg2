# Hito 7 — Indicadores Gold y comparativas

Gold transforma las publicaciones Silver verificadas de [H06](hitos-6.md)
en indicadores para los objetivos OE3 y OE5 del TFM. Los 16 edificios son
residencias de la categoría `Dormitory` de BDG2 y sirven de referencia para
un caso de estudio hotelero ficticio. La metodología
`bdg2-observed-energy-v1` queda pendiente de ratificación académica conjunta.

## Preguntas de trabajo

- ¿Cuánta electricidad se observó en cada edificio y cómo varía a lo largo
  del calendario nominal? `energy_periods` aporta totales, cobertura e
  intensidad para series temporales y comparaciones en H08 (OE3 y OE5).
- ¿A qué horas y en qué días se observan valores más altos o más bajos?
  `energy_profiles` calcula la media por intervalo horario elegible, con
  extremos y diagnósticos para perfiles y mapas de calor (OE5).
- ¿Cuánto influyen los atípicos y cuántas lecturas tienen meteorología
  utilizable? Los periodos conservan las dos poblaciones eléctricas y las
  tablas meteorológicas permiten inspeccionar parejas y cobertura por
  variable en H08 (OE5).

## Fuentes y unidades

La instantánea Bronze es `d1705071767240b383851a522caa1dee`. Las cuatro
publicaciones Silver y sus capturas vinculadas se leen por identidad y
versión Delta explícitas.

| Producto | Publicación | Versión · UUID Delta |
| --- | --- | --- |
| Eléctrica | `electrical-d1705071767240b383851a522caa1dee` | 0 · `d42f12d0-9dbb-410b-bdfe-552b02eb0edd` |
| IQR | `iqr-recovery-d1705071767240b383851a522caa1dee` | 0 · `3205c89c-e9ae-4de4-ad1e-55381f09d45c` |
| Contexto | `contextual-recovery-d1705071767240b383851a522caa1dee` | 0 · `c5509602-68d6-4a98-9b3a-6fdc1389c54e` |
| Meteorología | `weather-recovery-d1705071767240b383851a522caa1dee` | 0 · `1b987076-e3da-43b6-a8ab-faa7285034ef` |

El artículo de BDG2 documenta que las lecturas eléctricas de la variante
`raw` expresan la energía acumulada durante cada hora, en kWh.
Una suma mide energía observada y la media de las lecturas mide energía por
intervalo horario observado. La potencia en kW requeriría justificar la
duración física. La intensidad en kWh/m² depende del periodo y de los
servicios del edificio, por lo que su interpretación como eficiencia
requeriría evidencias adicionales. [Miller et al., Scientific Data](https://pmc.ncbi.nlm.nih.gov/articles/PMC7591488/)

## Metodología

La población principal incluye cada lectura eléctrica finita, incluidos
ceros, negativos si aparecen y atípicos. Las ausencias e incidencias se
cuentan por separado. Sin lecturas elegibles, los totales quedan nulos. Se
conservan 18 posiciones decimales en las sumas y se comprueba previamente
que todas las lecturas caben en el rango que admite la agregación exacta.
Medias y cocientes se expresan como números de doble precisión.

La cobertura divide las lecturas elegibles entre las posiciones horarias
previstas del calendario nominal entre el 1 de enero de 2016 y el 31 de
diciembre de 2017, ambos inclusive. Se esperan 24 horas por día, 8.784 en
2016, 8.760 en 2017 y 17.544 en el estudio por edificio. El calendario
mantiene las etiquetas de origen, con etiquetas de zona horaria sin
resolver en trece edificios. Se conserva cada periodo y se clasifica
como completo, incompleto con al menos el 95 %, incompleto por debajo del
95 % o sin lecturas elegibles. La comparación con el umbral usa los
recuentos enteros y precede al redondeo. La energía y la intensidad de los
periodos incompletos describen únicamente la parte observada.

La sensibilidad IQR aplica los límites inferior y superior aceptados para
la publicación eléctrica exacta. La suma de los atípicos conserva su signo.
La diferencia absoluta usa su magnitud si queda alguna lectura sin atípicos.
La diferencia relativa divide esa magnitud entre el valor absoluto de la
energía observada cuando es distinto de cero. La cobertura del periodo
corresponde a la población principal y el recuento de lecturas sin atípicos
se conserva por separado.

La intensidad divide la energía observada entre la superficie de origen
cuando es positiva y su estado contextual es válido. En comparaciones hay
que mostrar cobertura, horas elegibles, superficie, periodo, emplazamiento y
sensibilidad IQR. El 95 % es una referencia provisional. Dos edificios
pueden alcanzar ese umbral con distintas horas observadas. Los totales por
emplazamiento y cohorte abarcan solo los edificios seleccionados, con
recuentos de edificios seleccionados, contribuyentes y completos. La
intensidad se publica por edificio. Las superficies de la tabla de selección se han corregido con BDG2.
Las tres diferencias con la memoria siguen pendientes de corrección académica. [Selección y superficies](hitos-4.md)

## Productos

| Tabla | Granularidad | Campos principales |
| --- | --- | --- |
| `energy_periods` | Ámbito, entidad y día, mes, año o estudio | `scope`, `building_id`, `site_id`, `granularity`, `period_start`, `period_end`, `expected_positions`, `eligible_positions`, `missing_positions`, `absent_positions`, `invalid_positions`, `coverage`, `coverage_status`, `reference_eligible`, `observed_kwh`, `mean_hourly_kwh`, `min_hourly_kwh`, `max_hourly_kwh`, `floor_area_m2`, `intensity_kwh_m2`, `intensity_status`, recuentos de edificios y sensibilidad IQR |
| `energy_profiles` | Edificio y hora, día de semana ISO, mes del año o cruce hora y día de semana | `profile`, `hour`, `iso_weekday`, `month_of_year`, cobertura, lecturas elegibles, energía observada, media y extremos horarios, diagnósticos de ceros, negativos e IQR |
| `weather_observations` | Edificio, fecha nominal y segundo del día | `eligible_kwh`, estado eléctrico y meteorológico, etiqueta meteorológica seleccionada, tipo y desfase de asociación. Por variable incluye estado, señal de posible código especial, valor interpretado y valor elegible para emparejamiento |
| `weather_coverage` | Edificio, variable y mes o estudio (`month_start` nulo) | Unidad, posiciones, lecturas eléctricas elegibles, asociaciones, parejas válidas, claves meteorológicas distintas, incidencias, extremos y medias descriptivas |

Los campos comunes de sensibilidad son `lower_outliers`, `upper_outliers`,
`outlier_positions`, `eligible_without_outliers`, `without_outliers_kwh`,
`excluded_kwh`, `absolute_difference_kwh` y `relative_difference`. Los
campos contextuales incluyen estados de disponibilidad, emplazamiento,
superficie y zona horaria. La clave eléctrica usa la fecha y el segundo
nominal del día.

El denominador meteorológico es el número de lecturas eléctricas elegibles
del mismo edificio y periodo. Una pareja requiere asociación única, estado
numérico finito y ausencia de señal de código especial. Las unidades son °C
para temperatura del aire y punto de rocío, octas para nubosidad, mm
acumulados en 1 o 6 horas para precipitación, hPa para presión, grados
respecto al norte verdadero para dirección del viento y m/s para velocidad.
Los campos de precipitación se conservan por ventana. La dirección del
viento carece de media lineal. La combinación de sitio y etiqueta
meteorológica seleccionada permite identificar claves repetidas entre
edificios. El emparejamiento con etiquetas nominales permite exploración
descriptiva. La sincronización física, la causalidad y la inferencia
estadística requerirían decisiones y evidencias adicionales.

## Validación con BDG2 real

La publicación `gold-v1-d1705071767240b383851a522caa1dee` contiene las
cuatro tablas conciliadas. Cada identificador de tabla se forma con el
identificador de publicación seguido de `/` y el nombre de la tabla.

| Tabla | Filas | Versión · UUID Delta |
| --- | ---: | --- |
| `energy_periods` | 15.918 | 0 · `0dc9160b-0d2b-4a84-88a2-d7861a14b184` |
| `energy_profiles` | 3.376 | 0 · `71d09527-8397-4df0-914e-7a9e29ddb264` |
| `weather_observations` | 280.704 | 0 · `cc76ad8e-f4eb-4910-8e93-047c4ca8cef9` |
| `weather_coverage` | 3.200 | 0 · `5c7c1122-2034-4601-968a-5362061e9e85` |

Los metadatos de publicación y del commit Delta vinculan el identificador,
el esquema, la metodología, las dependencias Silver y las huellas de código
y configuración. Las sumas y los extremos eléctricos se almacenan como
`decimal(38,18)`. Los recuentos se almacenan como enteros y las coberturas,
medias, diferencias relativas e intensidades como `double`. La conciliación
verificó grupos, recuentos y energía contra Silver, aditividad entre días,
meses, años y estudio, y valores y estados de cada pareja meteorológica.
Los archivos de origen y las publicaciones Bronze y Silver conservaron sus
huellas.

### Electricidad

| Periodo | Energía observada (kWh) | Lecturas elegibles / previstas | Media (kWh por intervalo observado) |
| --- | ---: | ---: | ---: |
| 2016 | 8.356.307,36 | 140.392 / 140.544 | 59,52 |
| 2017 | 8.221.637,54 | 139.960 / 140.160 | 58,74 |
| Estudio | 16.577.944,91 | 280.352 / 280.704 | 59,13 |

Se observaron 352 ausencias, 6.114 ceros y ninguna lectura negativa.
Los 32 periodos anuales por edificio y los 384 mensuales superaron el
95 %. De los 11.696 días por edificio, 11.463 fueron completos y 52
quedaron por debajo del umbral. En el ámbito de la cohorte hubo 663 días
completos de 731. El mínimo diario observado fue 15.315,50 kWh el 4 de
julio de 2016, con 379 de 384 posiciones. El máximo fue 26.743,03 kWh el
29 de febrero de 2016, con 384 de 384. Los máximos mensuales de 2016 y
2017 correspondieron a octubre y marzo, respectivamente.

| Emplazamiento | Edificios seleccionados | Energía observada de estudio (kWh) | Lecturas elegibles / previstas |
| --- | ---: | ---: | ---: |
| Bull | 7 | 4.401.783,50 | 122.555 / 122.808 |
| Fox | 3 | 8.261.374,17 | 52.624 / 52.632 |
| Peacock | 3 | 1.598.669,28 | 52.541 / 52.632 |
| Robin | 3 | 2.316.117,95 | 52.632 / 52.632 |

La intensidad observada durante el estudio osciló entre 73,90 kWh/m²
en `Peacock_lodging_Nova` y 1.045,19 kWh/m² en `Fox_lodging_Wallace`.
Ambos periodos son incompletos. Wallace aportó el 37,1 % de la energía
observada de la cohorte. Las medias de la cohorte ponderadas por lecturas
elegibles fueron de 50,09 kWh por intervalo a las 05:00 y 65,50 kWh a las
20:00 nominales. La media del sábado fue 56,94 kWh por intervalo y la del
martes, 60,00 kWh. Estas comparaciones describen los registros del conjunto
seleccionado y están condicionadas por la contribución de cada edificio.

Los 5.909 atípicos (4.296 inferiores y 1.613 superiores) sumaron
132.251,42 kWh, el 0,798 % de la energía principal. La suma de la población
sin atípicos fue de 16.445.693,49 kWh, con 274.443 lecturas elegibles.

### Meteorología

Entre las 280.352 lecturas eléctricas elegibles, 233 carecieron de
asociación meteorológica y 32 se rechazaron por duplicidad conflictiva.
La disponibilidad restante varía por variable. En particular, 279.817
parejas de temperatura del aire correspondieron a 70.048 claves
meteorológicas distintas. Los resultados de la cohorte por variable son
los siguientes.

| Variable | Parejas válidas | Cobertura de parejas | Claves sitio y etiqueta distintas |
| --- | ---: | ---: | ---: |
| Temperatura del aire | 279.817 | 99,81 % | 70.048 |
| Punto de rocío | 279.162 | 99,58 % | 69.953 |
| Nubosidad | 155.740 | 55,55 % | 37.899 |
| Precipitación de 1 h | 218.721 | 78,02 % | 50.570 |
| Precipitación de 6 h | 7.136 | 2,55 % | 1.990 |
| Presión al nivel del mar | 275.225 | 98,17 % | 69.150 |
| Dirección del viento | 235.916 | 84,15 % | 62.204 |
| Velocidad del viento | 278.237 | 99,25 % | 69.787 |

## Preparación de H08

El lector `read_gold` requiere el nombre de la tabla, el identificador de
publicación, el UUID y la versión Delta. Verifica los metadatos de
publicación, el commit y su esquema antes de devolver la tabla. [Lector Gold](../src/tfm_lakehouse/gold/reader.py)

- Energía mensual y diaria. Filtrar `energy_periods` por ámbito, entidad y
  granularidad. Una entidad aporta como máximo 24 meses o 731 días. Usar kWh
  y diferenciar con marcas los periodos incompletos.
- Comparación anual. Seleccionar las 32 filas de ámbito edificio y año.
  Mostrar energía e intensidad en paneles separados, con posiciones
  elegibles, superficie y cobertura. Acompañar con un panel de energía con
  y sin atípicos o con la contribución de estos.
- Perfiles. Filtrar `energy_profiles` por edificio y tipo de perfil. Una
  línea por hora usa 24 puntos, y un mapa de calor usa 168 celdas para hora
  y día ISO. Mostrar kWh por intervalo elegible.
- Temperatura y electricidad. Filtrar `weather_observations` por edificio,
  mes y pareja válida. Cada selección tiene hasta 744 posiciones. Mostrar
  °C y kWh por intervalo, y adjuntar la cobertura por variable de
  `weather_coverage`. Las claves repetidas limitan la inferencia conjunta
  entre edificios.
