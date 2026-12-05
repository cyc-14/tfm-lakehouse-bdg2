# Hito 12 — Reproducibilidad y cierre del TFM

**Estado:** cierre técnico documentado; aceptación académica pendiente. **Responsabilidad:** ambos autores, con revisión
cruzada. **Objetivos:** OE1–OE7. **Requisito previo:** validación H11 aceptada.

## Finalidad

Entregar un prototipo local reproducible y una memoria académica cuyas
afirmaciones correspondan al software y a **evidencias realmente observadas**,
incluidos los fallos encontrados y las limitaciones pendientes.

## Actividades incrementales

1. Revisar los criterios de todos los hitos, separando funcionalidades
   diseñadas, implementadas, probadas con sintéticos, validadas con BDG2,
   medidas o finalmente descartadas.
2. Verificar el `README.md` general en español, las guías técnicas,
   dependencias, comandos, configuraciones y procedimiento de recuperación.
3. Elaborar una matriz de trazabilidad: objetivos OE1–OE7, metodología,
   implementación, pruebas, resultados, límites y secciones de la memoria.
4. Revisar los capítulos de desarrollo y evaluación, código y datos,
   conclusiones, limitaciones y prospectiva con sus evidencias originales.
5. Realizar revisión cruzada, comprobación de citas y una reproducción del
   entorno desde cero cuando sea viable; registrar los impedimentos.

## Entregables previstos

- Código final y pruebas sintéticas, instalación reproducible y ejemplos
  correspondientes al alcance realmente implementado.
- Documentación publicable, índice de evidencias y procedencia de datos,
  manteniendo CSV reales, informes privados y credenciales fuera de Git.
- Memoria en español revisada, figuras y tablas respaldadas por resultados
  y descripción clara de las contribuciones individuales.

## Criterios de aceptación

- [ ] Los objetivos OE1–OE7 tienen evidencias o se identifican
      expresamente como cumplidos solo parcialmente.
- [ ] El procedimiento documentado reproduce el flujo sintético acordado;
      las condiciones de uso de datos reales se explican por separado.
- [ ] Toda cifra, medición de rendimiento y figura deriva de un método
      y una ejecución identificables.
- [ ] La documentación pública y la memoria están en español de España.
      Código, identificadores, nombres de pruebas, docstrings y comentarios
      técnicos están en inglés; comandos y contratos conservan sus nombres.
- [ ] Ambos autores revisan la coherencia técnica y académica y registran
      las limitaciones y líneas de trabajo futuro.

## Issues de GitHub propuestos

- `[H12] Revisar cumplimiento de hitos, evidencias y riesgos abiertos`
- `[H12] Verificar reproducibilidad y documentación del entorno`
- `[H12] Vincular OE1–OE7 con las evidencias de la memoria`
- `[H12] Completar revisión técnica y académica cruzada`

## Límites

No publicar datos originales o restringidos, inventar ejecuciones
satisfactorias ni dar por otorgadas aprobaciones académicas no recibidas.
Las fechas de entrega y defensa se gestionarán con el calendario oficial
que confirmen los autores.


## Entorno, datos y ejecución

El [README](../README.md#entorno-verificado) reúne la instalación y la
ejecución sintética y real. El entorno medido en WSL2 usó Python 3.11.17,
OpenJDK 17.0.21.1, PySpark 3.5.7 y Delta 3.3.3. El proyecto exige Python
3.11, fija las versiones de Spark y Delta y usa Java 17. Las versiones de
las demás dependencias constan en `requirements.lock`; las bibliotecas de
visualización son opcionales para la instalación básica y necesarias para
generar figuras. El perfil integral requiere servicios `systemd --user`,
cgroup v2 con controladores y contadores indicados en el README, Landlock
ABI 3 o superior y espacio local suficiente. El perfil real exige un límite
de memoria revisado y los tres JAR locales con las huellas de la plantilla.

BDG2 se obtiene de la [publicación oficial v1.0](https://doi.org/10.5281/zenodo.3887306)
y se cita junto al [artículo del conjunto](https://doi.org/10.1038/s41597-020-00712-x).
El operador prepara bajo `data/raw/bdg2/` el inventario
`source_manifest.json` y los archivos `data/meters/raw/electricity.csv`,
`data/metadata/metadata.csv` y `data/weather/weather.csv`.
La [plantilla real](../config/bdg2.example.toml) fija rutas, tamaños y
SHA-256 mediante una copia privada `config/bdg2.toml`. El ejecutor verifica
el inventario y los originales. Las huellas locales verificadas no prueban
por sí solas la equivalencia del archivo de distribución externo. La
[selección aprobada](hitos-4.md) enumera los 16 edificios.

La configuración privada, datos y salidas se excluyen mediante `.gitignore`.
La ejecución real requiere la autorización explícita y los valores
`TFM_REAL_CONFIG` y `TFM_REAL_EXECUTION_SHA256` como se indica en el
README. Cada ejecución reserva un destino nuevo. La selección histórica
requiere el ID, el propietario y el SHA-256 de confianza. El lector
`execution_publication.open_execution` verifica la aceptación, las
dependencias y las versiones fijadas antes de entregar los DataFrames.
El comando `visualization from-execution` documentado en el README consume
una publicación aceptada y crea otra reserva.

La exportación académica conservada es un procedimiento puntual, sin comando
público genérico. Su script histórico y la salida se identifican a
continuación. Una nueva exportación requiere revisar y autorizar sus rutas y
efectos. Los cuatro CSV ya exportados pueden leerse sin volver a iniciar Spark.

## Productos y límites de interpretación

Bronze conserva electricidad ancha, metadatos y meteorología de origen.
Silver interpreta valores numéricos y etiquetas temporales nominales, conserva
linaje y produce diagnósticos eléctricos, IQR, contexto y asociación
meteorológica. [Contratos de Bronze](hitos-1-2.md) ·
[Electricidad e IQR](hitos-5.md) · [Contexto y meteorología](hitos-6.md)

Las cuatro tablas Gold se describen en el [contrato analítico](hitos-7.md):

- `energy_periods` contiene energía observada y cobertura por edificio,
  emplazamiento o cohorte y día, mes, año o estudio.
- `energy_profiles` agrupa por edificio y hora, día ISO, mes del año o
  combinación de hora y día. Las particiones se analizan por separado.
- `weather_observations` registra cada posición nominal y la selección,
  calidad y elegibilidad de las variables meteorológicas.
- `weather_coverage` resume parejas válidas por edificio, mes o estudio y
  variable, con recuento de claves meteorológicas distintas.

La energía se expresa en kWh, la superficie en m² y la intensidad observada
en kWh/m². La cobertura eléctrica divide lecturas finitas entre posiciones
nominales previstas. La cobertura meteorológica divide parejas válidas entre
lecturas eléctricas elegibles. Los niveles de ámbito y periodo se solapan y
no deben sumarse entre sí. Las sumas principales incluyen ceros y atípicos.
La sensibilidad IQR conserva aparte la energía señalada y no acredita errores
de medición. Los nulos indican ausencia de valor aplicable o elegible. En los
CSV exportados se representan como `\N`; la cadena vacía queda vacía.

La selección utiliza residencias BDG2 para un caso hotelero ficticio en
2016–2017. Las etiquetas temporales no acreditan instantes físicos UTC y
trece edificios mantienen zona histórica sin resolver. La meteorología tiene
cobertura desigual y varias parejas pueden compartir una misma observación.
Las figuras muestran asociaciones descriptivas. La evaluación técnica se
limita a lotes locales y tres repeticiones por condición, con caché del
sistema operativo sin controlar. La suspensión de Real-3 condiciona su
comparabilidad temporal. No se midió directamente el heap de la JVM. La
recuperación verificada es lógica y las tareas analíticas fueron internas.

## Evidencias y verificación

Los expedientes bajo `data/` son locales e ignorados por Git. Desde la raíz
del proyecto, las comprobaciones siguientes leen inventarios existentes.
Cada una requiere los archivos locales a los que apunta su inventario.

| Evidencia | Identidad, alcance y procedimiento |
| --- | --- |
| Integridad y recuperación | [Guía de recuperación](hitos-9.md), expedientes `data/checks/h09-1/`, `h09-2/` y `h09-3/`. Los ensayos históricos documentan recuperación lógica y fallos controlados. La guía contiene sus condiciones y resultados. |
| Publicación BDG2 | `real-d828cbcb94f1472bb9fb1ca7bf39c2a4`, manifiesto SHA-256 `13ed628a7ea5c0a20a6f95f7a22665d8ce9a6fb25c1a48daa55190af05581343`. Inventario `data/checks/bdg2-integral.BhRcZdne/SHA256SUMS`. La selección verifica identidad, dependencias y versiones. |
| CSV Gold | `data/lakehouse/real/executions/gold-export-ce093243b83f4c2ba194b2c6cbf90492/evidence/export/`. Su `README.txt` y `schema.json` describen tablas y tipos. El procedimiento histórico puntual está en `data/checks/gold-export-retry-20261205/export.py`. |
| Figuras | Portafolio `data/lakehouse/real/executions/portfolio-real-d828cbcb94f1472bb9fb1ca7bf39c2a4/portfolio/`, inventario `data/checks/visualization-real.rMCG5dJQ/SHA256SUMS`. El README documenta la creación de otra reserva. La figura anual usa `building_year` para valores y `buildings` para orden. |
| Evaluación técnica | `data/checks/technical-evaluation/results-3025e0512448/`, doce campañas válidas, con tres integrales. `run_evaluation.py`, `results.csv` y `report.md` registran protocolo y medidas. El suplemento `data/checks/technical-evaluation/clock-supplement-20261205/` conserva los eventos facilitados y la interpretación de Real-3. |
| Validación independiente | `data/checks/analytical-validation/results-UbgDj2vj/`, 303.198 filas Gold, 13.766.476 campos y 4.794 filas de trazado contrastados. El informe conserva el fallo documental y la ratificación pendiente. |
| Reproducción histórica | `data/checks/analytical-validation/reproduccion-odlAjZry/` reproduce los 55 controles históricos y añade un control de identidad. Su entrada documental histórica no se fijó por SHA-256 en la validación original. El procedimiento y comando están en `data/checks/analytical-validation/supplement-DGPLL69E/README.txt`. |

```bash
sha256sum --strict -c data/checks/bdg2-integral.BhRcZdne/SHA256SUMS
sha256sum --strict -c data/checks/h09-1/historical-identity/SHA256SUMS
sha256sum --strict -c data/checks/h09-2/execution-manifest/SHA256SUMS
sha256sum --strict -c data/checks/h09-3/accepted-generation.GkwIYZ/SHA256SUMS
sha256sum --strict -c data/checks/visualization-real.rMCG5dJQ/SHA256SUMS
sha256sum --strict -c data/checks/technical-evaluation/results-3025e0512448/SHA256SUMS
sha256sum --strict -c data/checks/technical-evaluation/clock-supplement-20261205/SHA256SUMS
(cd data/lakehouse/real/executions/gold-export-ce093243b83f4c2ba194b2c6cbf90492/evidence/export && sha256sum --strict -c SHA256SUMS)
(cd data/checks/analytical-validation/results-UbgDj2vj && sha256sum --strict -c SHA256SUMS)
(cd data/checks/analytical-validation/supplement-DGPLL69E && sha256sum --strict -c SHA256SUMS)
(cd data/checks/analytical-validation/reproduccion-odlAjZry && sha256sum --strict -c SHA256SUMS)
```

Estas comprobaciones verifican integridad de archivos, con `OK` en las
entradas coincidentes y `FAILED` en las discrepantes. Los dos inventarios
históricos indicados a continuación devuelven un código distinto de cero. La reproducción de cálculos, las campañas y la recuperación lógica
tienen alcances distintos, definidos en sus expedientes.

Los dos inventarios históricos incluyen archivos del árbol de trabajo.
Ocho entradas difieren del árbol actual. Sus contenidos originales se
recuperaron exactamente de Git, con las huellas siguientes. El archivo
`docs/hitos-9.md` aparece en ambos inventarios con versiones distintas.

| Inventario | Archivo | SHA-256 histórico recuperado | SHA-256 actual | Revisión |
| --- | --- | --- | --- | --- |
| `historical-identity` | `docs/hitos-9.md` | `2a91ffbe8c92d51858b9792409360c692b05f19399fdeba02385bbabd5a4d3d6` | `0dc430752d3156a1ced053592ee2fd383e667df3b5414d105b5a1999022fa1c7` | `778bef3675e41fa204e640c637bc1b74253ea5da` |
| `historical-identity` | `src/tfm_lakehouse/ingestion/historical_snapshot.py` | `96430dcf1e4ea28abb793e0d34c0fde5185ff9520de9cc7cfb9f0b8487d7453f` | `00aa16d296a6ad8381f48fe03e82b02d2107359af13a19a93e60ca95963c399b` | `778bef3675e41fa204e640c637bc1b74253ea5da` |
| `execution-manifest` | `docs/hitos-9.md` | `f2c13d9fd4cf4ee77f74cb1341a843198897f6719a5a41a9157363e15d0605a9` | `0dc430752d3156a1ced053592ee2fd383e667df3b5414d105b5a1999022fa1c7` | `8c134268c3c7380d99d8357a1f696ac5be07e9af` |
| `execution-manifest` | `src/tfm_lakehouse/execution_manifest.py` | `82f13acd0601b8964ecf56e4c4568e2ec118d0f05240dbfc0fd63fe2e1b709d3` | `307020f75e43784c3c12008777774177d262273303c53fa09585bd901f9efb35` | `8c134268c3c7380d99d8357a1f696ac5be07e9af` |
| `execution-manifest` | `src/tfm_lakehouse/execution_publication.py` | `e92bc78eb71addd0ca5b4d6aab49c0727f313ba30d9a58ec7b71da94a9862b57` | `aedeb696260b019ba7f20a1056827ff7774359d5bf62893de7b60df04b299c40` | `8c134268c3c7380d99d8357a1f696ac5be07e9af` |
| `execution-manifest` | `src/tfm_lakehouse/gold/synthetic.py` | `b5fe83cabbc44c5c8908d7d035021dfb816b1864bbec759e4ee796cad9cad1b4` | `e29723344a79e72bfab2ae0c4a8650b7476d4ee4ac127eb25bc1970655c3a5da` | `8c134268c3c7380d99d8357a1f696ac5be07e9af` |
| `execution-manifest` | `src/tfm_lakehouse/resource_spark.py` | `0582e25b2e3a6525260bd9ef6bb53b484f34522c0a07336876209e7df86bd2d4` | `7cd07b78dd6aa6fd8a860e96665808ef293409f69d962aa84b7d8ed0a5538fa0` | `8c134268c3c7380d99d8357a1f696ac5be07e9af` |
| `execution-manifest` | `src/tfm_lakehouse/resource_supervisor.py` | `245728ee5652ff3b9ce22c2f6548fdfbb0e21228a70dcdce26884092019ac537` | `3a9b7e54faa4b10218f571b47ab2b9473dc923523cbcafc3063ed4a01874fec8` | `8c134268c3c7380d99d8357a1f696ac5be07e9af` |

En cada fila el SHA-256 recuperado coincide con el esperado por el
inventario. Las demás entradas de ambos inventarios y todas las entradas
de `accepted-generation` coinciden con sus archivos actuales. La diferencia
refleja evolución de código y documentación. Las fuentes y la publicación
real aceptada tienen sus propios manifiestos e inventarios verificados.

Desde la raíz se puede comprobar cualquier fila con:

```bash
git --no-optional-locks show REVISION:RUTA | sha256sum
```

Sustituir `REVISION` y `RUTA` por los valores de la fila. El resultado
debe coincidir con la columna histórica. La instalación limpia desde cero
y la revisión académica conjunta permanecen pendientes.

## Trazabilidad de objetivos y revisión académica

El [registro de hitos](milestones.md) relaciona OE1–OE7 con los resultados
siguientes. La formulación literal y los criterios académicos de los
objetivos deben cotejarse con la memoria, que no se ha revisado aquí. La
aceptación académica de todos los objetivos permanece pendiente.

| Objetivos | Evidencia técnica disponible | Límite pendiente de revisión |
| --- | --- | --- |
| OE1 | Caracterización y selección de 16 edificios, H03–H04 | Procedencia del archivo externo y contraste con la memoria |
| OE2 | Entorno y conservación Bronze, H01–H02 | Reproducción del entorno desde cero y revisión académica |
| OE3 | Bronze, Silver, Gold y recuperación lógica, H02 y H05–H09 | Alcance de recuperación y condiciones del entorno |
| OE4 | Selección, calidad y validación independiente, H04–H06 y H11 | Ratificación de reglas y revisión de la memoria |
| OE5 | Indicadores Gold y figuras, H07–H08 y H11 | Ratificación de comparabilidad e interpretación |
| OE6 | Versionado, integridad y evaluación técnica, H02, H09 y H10 | Repeticiones limitadas y suspensión de Real-3 |
| OE7 | Figuras y tareas internas, H08 y H11 | Revisión de utilidad con los autores |

Antes del cierre, los autores deben corregir en la memoria las superficies
de Dorthy a 5.842,9 m², Wallace a 5.885,2 m² y Danielle a 4.188,6 m²,
incluidos los cálculos afectados. Deben incorporar las medidas y límites
de H10, la suspensión de Real-3, el alcance de H11 y la dependencia de la
figura anual. La ratificación conjunta pendiente comprende metodología,
tiempo nominal, IQR, cobertura e intensidad, meteorología, tareas internas,
alcance experimental y correcciones documentales. También quedan pendientes
la revisión cruzada de la memoria, las citas y contribuciones individuales.
