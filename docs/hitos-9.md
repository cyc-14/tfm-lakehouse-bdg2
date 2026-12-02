# Hito 9 — Integridad y recuperación integral

**Estado:** H09.1 y H09.2 verificados en sus perfiles sintéticos.
Recuperación integral pendiente. **Responsabilidad:** Carlos
dirige la validación técnica e Irantzu revisa la semántica y trazabilidad.
**Objetivos:** OE3, OE6. **Requisitos previos:** flujo H05–H08 implementado.

## Finalidad

Comprobar que una ejecución local produce resultados Silver y Gold
**coherentes entre versiones, auditables y recuperables**, incluso tras
reejecuciones normales y fallos controlados. Deben respetarse las garantías
de publicación ya establecidas para Bronze.

## Actividades incrementales

1. Definir dependencias de ejecución y contratos de lectura y escritura,
   fijando cada entrada a publicaciones y versiones compatibles.
2. Establecer un mecanismo de publicación o manifiesto de resultados entre
   capas que impida interpretar tablas parcialmente actualizadas como
   pertenecientes a una única ejecución satisfactoria.
3. Probar reejecuciones, versiones ausentes u obsoletas y fallos entre
   escrituras de tablas, sin alterar los CSV originales.
4. Comprobar recuperación desde publicaciones completas anteriores y
   documentar las condiciones de conservación de versiones.
5. Ejecutar, si se autoriza, el flujo sobre el subconjunto BDG2 revisado,
   conservando evidencias privadas y resultados agregados publicables.

## H09.1 — Identidad histórica y lectura

La identidad Bronze sintética versionada parte del identificador y SHA-256
de un manifiesto satisfactorio conocido. Por tabla registra el UUID y la
versión Delta, la huella del esquema, el recuento, los metadatos y huella
del commit, los registros JSON necesarios y los Parquet activos. La lectura
reproduce las altas y bajas hasta la versión elegida y contrasta los
archivos que abre Spark. Un commit posterior legítimo queda fuera de
esa identidad. Las huellas se vuelven a comprobar al terminar el uso.

El perfil admite tablas locales del escritor Bronze con Parquet sin
particiones ni máscaras de borrado y una secuencia JSON íntegra desde
v0. Si falta un registro necesario, un checkpoint por sí solo resulta
insuficiente para este contrato. El lector conserva la exigencia de
versión, esquema, recuento y metadatos de commit de H02 y añade UUID y
huellas de contenido.

El contrato histórico se emite por separado, mientras los lectores
heredados todavía pueden conciliar la publicación. La identidad
contextual fija la Silver eléctrica y Bronze. La meteorológica fija
además el contexto y su captura meteorológica. La lectura verifica
dichos padres y la salida Delta sellada sin volver a asociar meteorología
ni resolver zonas horarias. Los contratos anteriores conservan sus
archivos y comprobaciones. Una publicación heredada cuyo árbol Bronze
o recursos de zona hayan cambiado necesita una identidad verificable
capturada previamente. La emisión actual no puede autenticar de forma
retroactiva una identidad no registrada.

### Procedimiento de lectura sintética

1. Obtener la identidad con `capture_bronze_identity(spark, config,
   publication_id, manifest_sha256)` a partir del manifiesto conocido.
2. Para contexto o meteorología, obtener la identidad con
   `capture_synthetic_publication_identity(spark, config, kind,
   publication_id, workspace, bronze)`. Conservar la identidad y su
   SHA-256 canónico, obtenido con `identity_sha256`, con la evidencia.
3. Abrir la identidad exacta mediante `open_historical_bronze` u
   `open_historical_synthetic_publication` y materializar la consulta
   dentro del bloque `with`. Mantener disponibles los archivos fijados.
   Las comprobaciones protegen ante cambios observables en un espacio de
   trabajo cooperativo.

### Recursos de zona horaria

La lectura histórica devuelve los estados conservados en la publicación.
Una reejecución del enriquecimiento resuelve las etiquetas con los
recursos efectivos de su proceso. `compare_timezone_resources` usa la
precedencia de `ZoneInfo` y compara, por etiqueta, estado, recurso y
SHA-256 con los valores registrados. Una coincidencia se limita a esos
recursos. La regeneración exacta de un entorno histórico requiere
acreditar también sus recursos efectivos durante la transformación.

El proceso comprobado resuelve `Europe/London` con el fichero del sistema,
cuya huella coincide con H06. Resuelve `US/Central`, `US/Eastern` y
`US/Mountain` con `tzdata` 2026.6. H06 conservó esas tres etiquetas como
desconocidas en trece edificios. Esta diferencia impide afirmar que
una nueva transformación con el entorno actual reproduzca exactamente
aquella salida.

### Verificación sintética

- 5 pruebas de identidad, zonas horarias e integración con publicaciones
  Delta. Tras avanzar las tres tablas Bronze a v1, se materializaron 32
  filas del contexto y 32 del producto meteorológico fijados a v0.
- 12 pruebas con el código final de Bronze. La lectura de una versión con
  varios Parquet se contrastó con `versionAsOf` tras un commit posterior.
  Los casos incluyen rechazo de datos alterados, archivos ausentes, UUID
  distinto, manifiesto incorrecto y regresiones del lector heredado.
- 13 pruebas de comparación de recursos de zona y regresión de los
  lectores contextuales y meteorológicos.
- 1 relectura adicional de ambos productos con el código final. Reutilizó
  las publicaciones sintéticas anteriores, con Bronze ya avanzado, y
  materializó sus filas dentro del bloque de verificación.

Todas las pruebas enumeradas pasaron. Los cuatro comandos duraron 11 min
7,25 s, 27,38 s, 0,95 s y 12,65 s, respectivamente. Sus picos de RSS
medidos por GNU `time` fueron 116 344, 66 680, 80 704 y 75 092 KiB. La
medición no agrega la memoria del árbol de procesos Spark. Las pruebas
ejercitan la integridad de cada versión y sus vínculos de lectura. La
publicación coordinada y la recuperación integral entre capas quedan
pendientes.

El código de identidad reside en
[`ingestion/historical_snapshot.py`](../src/tfm_lakehouse/ingestion/historical_snapshot.py)
y [`silver/historical_publication.py`](../src/tfm_lakehouse/silver/historical_publication.py).
Las pruebas nuevas están en
[`tests/ingestion/test_historical_snapshot.py`](../tests/ingestion/test_historical_snapshot.py)
y [`tests/silver/test_historical_publication.py`](../tests/silver/test_historical_publication.py).

## H09.2 — Manifiesto de ejecución y publicación del conjunto

El esquema `tfm-execution-manifest`, versión 1, admite el perfil reducido
`synthetic-weather-chain-v1`. Cada ejecución corresponde a una campaña
sintética D39 identificada y reservada para un solo uso. Requiere tres
CSV inventados en `raw/` y los JAR locales del perfil Spark D46. Este
perfil comprende diez tablas obligatorias. En Gold incluye observaciones
y cobertura meteorológicas. El flujo real H07 incluye también los dos
productos energéticos, que usan la Silver eléctrica, los límites IQR y
el contexto. Mantiene su contrato y procedimiento de publicación.

### Dependencias y evidencias

| Producto obligatorio | Entradas directas |
| --- | --- |
| Bronze electricidad, metadatos y meteorología | El CSV correspondiente a cada tabla |
| Silver eléctrica | Bronze electricidad |
| Captura contextual | Silver eléctrica y Bronze metadatos |
| Silver contextual | Captura contextual |
| Captura meteorológica | Silver contextual y Bronze meteorología |
| Silver meteorológica | Captura meteorológica |
| Gold `weather_observations` | Silver meteorológica |
| Gold `weather_coverage` | Gold `weather_observations`, releída de Delta |

El manifiesto fija el identificador de ejecución y de cada publicación,
los SHA-256 de los CSV, la identidad histórica de H09.1, los UUID y
versiones Delta, los recuentos, las huellas de esquema, commit, ficheros
y evidencias correspondientes, y los contratos aplicados. Cada arista
fija el SHA-256 de la identidad exacta de su padre. En Gold las aristas
también forman parte de la intención registrada en el commit. La
conciliación registra las comprobaciones y sus referencias independientes.
Por ejemplo, la conciliación H07 de cobertura contrasta la salida con
la Silver meteorológica. Incluye la huella del perfil Spark y las
huellas de recursos horarios observados por el proceso de transformación.
La lectura histórica conserva los resultados publicados.

### Publicación y selección

1. Reservar una campaña D39 nueva. Preparar tres CSV de hasta 64 KiB
   cada uno, llamados `electricity.csv`, `metadata.csv` y `weather.csv`,
   y provisionar los JAR locales. Ejecutar `launch_execution(campaign)`.
2. D46 reserva el expediente. Su proceso hijo usa las publicaciones
   usuales de Bronze y Silver y crea dos destinos Gold exclusivos. El
   hijo registra un candidato `verified-execution.json` después de
   conciliar las salidas y comprobar el conjunto obligatorio.
3. El supervisor contrasta el candidato y sus identidades tras el cierre
   de Spark. Solo con `supervised_success` confirmado se promociona el
   manifiesto a `accepted/manifest.json`. Se conserva su SHA-256 de
   bytes, devuelto por `launch_execution`, junto con el identificador
   de ejecución y de propietario. Los expedientes fallidos conservan
   sus propios artefactos. Un identificador reservado es de un solo uso.
4. Abrir la ejecución con `open_execution(spark, execution_id, owner_id,
   expected_sha256)` y materializar las consultas dentro del bloque
   `with`. El lector exige el SHA-256 externo y comprueba el candidato,
   el cierre supervisado, las identidades y las tablas retenidas. La
   selección es explícita. Cada archivo ausente, contrato incompatible
   o identidad incorrecta provoca un rechazo.

La promoción mueve un directorio de preparación exclusivo al nombre
`accepted` dentro del mismo directorio en el sistema de archivos local
de la campaña. Se sincronizan el fichero, el directorio de preparación
y el directorio padre tras el renombrado. Una interrupción anterior al
renombrado deja, como máximo, un candidato o un directorio de preparación.
Si falla la sincronización posterior, se comunica que el nombre es visible
y que la durabilidad de esa operación queda sin confirmar. Un destino
aceptado se conserva. El protocolo coordina participantes locales y la
transacción Delta cubre cada tabla por separado.

Para leer una ejecución hay que conservar su manifiesto aceptado, el
expediente de conciliación y supervisión y las identidades y tablas
requeridas. Bronze admite commits posteriores si el snapshot fijado
continúa íntegro. Las tablas derivadas se conservan como publicaciones
inmutables en v0 y el manifiesto incluye sus capturas. La lectura no
regenera, repara ni revierte tablas. Quedan pendientes la campaña de
recuperación controlada entre varias generaciones y la validación ante
pérdida física del almacenamiento.

### Verificación sintética

Pasaron 17 pruebas del manifiesto y de la promoción, 26 regresiones de
lectores y del supervisor, y tres regresiones Gold. Una prueba auxiliar
con el fixture meteorológico sellado de H09.1 concilió 32 observaciones y
256 filas de cobertura en Delta. Comprobó la identidad del padre en la
intención de cobertura. Un fallo inyectado en un destino separado dejó
las observaciones en v0 y la cobertura y aceptación ausentes. Los
marcadores Gold del primer destino conservaron sus bytes.

Los tres primeros intentos de la prueba integral con D46 terminaron
con `ProcessLookupError` (`errno=3`) durante la medición de miembros.
D46 invalidó las muestras de RSS y memoria, detuvo la carga y confirmó
la recogida de procesos. Ninguno produjo un candidato verificado o un
manifiesto aceptado.

Los tres intentos duraron 7 min 48,85 s, 19,54 s y 1 min 44,69 s. D46
observó picos de RSS de sesión de 2,59, 1,25 y 2,19 GiB, respectivamente.
Los JUnit y las muestras que motivaron las paradas se conservan en el
expediente privado `data/checks/h09-2/execution-manifest/`. Los máximos de
GNU `time` del expediente corresponden a los comandos medidos y no
agregan el árbol de procesos Spark.

### Validación integral supervisada — H09.2.3

El 02/12/2026 se ejecutó una campaña integral con el perfil sintético
meteorológico y la corrección de muestreo D46 de H09.2.2. La prueba pasó.
El manifiesto aceptado contiene las diez tablas en Delta v0 y fija sus
identidades, contratos, dependencias directas y evidencias de conciliación.
Bronze verificó 1 fila eléctrica, 16 de metadatos y 1 meteorológica.
Cada tabla Silver, incluidas las dos capturas, verificó 16 filas.
Gold concilió 16 observaciones y 256 filas de cobertura. El commit de
cobertura fija la identidad exacta de las observaciones releídas de Delta.

D46 confirmó `supervised_success` con código cero, muestras finales de
procesos y disco válidas, ausencia de paradas y recogida completa. El
manifiesto se aceptó con las huellas del candidato verificado y del cierre
supervisado. Los casos separados de fallo temprano y de fallo tras el
commit de observaciones Gold quedaron sin manifiesto integral aceptado.

Después de avanzar las tres tablas Bronze a v1, la prueba seleccionó por
ID y SHA-256 el conjunto original en v0 y comprobó sus esquemas y
recuentos. Dentro del bloque verificado materializó la temperatura Bronze
original de 12 °C, las 16 observaciones Gold con ese valor y la cobertura
de la variable. Al salir volvió a comprobar las dependencias y el
manifiesto conservó sus bytes. El perfil excluye los dos productos Gold
energéticos. La recuperación entre generaciones sigue pendiente.

La operación supervisada duró 680,22 s y el comando completo, 714,24 s.
D46 conservó 681 muestras de procesos y 138 de almacenamiento. Registró
un máximo de RSS de sesión muestreado de 2,73 GiB y de memoria efectiva
del 35,87 %. La CPU sumó 1.142,59 s entre 5.205 pares de observaciones
de la misma instancia de proceso. El extractor de métricas Spark alcanzó
su límite de 64 MiB. Sus contadores describen el prefijo leído y el
registro completo de eventos queda en el expediente privado H09.2.3.

## Entregables previstos

- Procedimiento reproducible de ejecución y dependencias entre capas.
- Manifiesto de ejecución, versiones de tablas y documentación de fallos.
- Pruebas de integración y regresión sintéticas; acta separada de cualquier
  validación realizada con datos reales.

## Criterios de aceptación

- [ ] Todas las tablas derivadas remiten a las versiones correctas de sus
      entradas y a los contratos analíticos aprobados.
- [ ] Un fallo entre varias tablas no se comunica como transacción global
      satisfactoria; la recuperación identifica un conjunto completo anterior.
- [ ] Las rutas de entrada y salida permanecen separadas e inalteradas.
- [ ] Las reejecuciones presentan recuentos conciliados y cambios de versión
      documentados.
- [ ] Las pruebas cubren operaciones normales, fallos parciales, versiones
      inaccesibles y manifiestos inválidos, con resultados ejecutados.

## Issues de GitHub propuestos

- `[H09] Definir contratos de versiones y manifiesto entre capas`
- `[H09] Implementar publicaciones y lecturas coherentes`
- `[H09] Probar fallos parciales, reejecuciones y recuperación`
- `[H09] Revisar evidencias de ejecución integral con BDG2`

## Límites y condición de avance

Delta garantiza transacciones **por tabla**, no de forma conjunta para
Bronze, Silver y Gold. No ejecutar `VACUUM` ni eliminar versiones necesarias
para la recuperación. H10 requiere un flujo integral repetible.
