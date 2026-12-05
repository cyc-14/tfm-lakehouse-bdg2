# Arquitectura Lakehouse para la gestión y análisis energético multisede en el sector hotelero

Trabajo Fin de Máster — UNIR. Autores: Carlos e Irantzu.

Prototipo local con Apache Spark y Delta Lake para integrar datos históricos de
Building Data Genome Project 2 (BDG2). La organización hotelera es ficticia;
BDG2 no representa una cadena hotelera y sus edificios no se reclasifican como hoteles.

## Estado

El entorno verifica escritura y lectura Delta. Bronze admite electricidad
en formato ancho, metadatos y meteorología opcional. Hay herramientas
de caracterización y ejecuciones reales históricas contrastadas. Su evolución
eléctrica v2 solo se ha probado con datos sintéticos; el cierre académico global
de la caracterización sigue pendiente.

Los CSV locales de BDG2 permitieron reproducir la [selección de 16 edificios](docs/hitos-4.md).
El contraste con el libro de trabajo y la
verificación independiente del archivo de distribución siguen pendientes.
La [capa Silver eléctrica](docs/hitos-5.md) implementa transformación, interpretación numérica
y temporal nominal, vínculo Bronze, publicación Silver, diagnóstico de calidad,
motor IQR y publicación IQR versionada, con verificación sintética documentada.
La orquestación Silver → IQR está implementada con verificación sintética
parcial. El cierre formal de la capa Silver eléctrica está pendiente.
La [integración de contexto y meteorología](docs/hitos-6.md) ha completado la validación técnica con BDG2
real. Silver eléctrica, IQR, contexto y meteorología disponen de
publicaciones conciliadas y vinculadas a la misma instantánea Bronze.
La [capa Gold](docs/hitos-7.md) documenta energía observada, perfiles nominales,
intensidad por superficie y cobertura meteorológica con cuatro tablas Gold
conciliadas con BDG2 real. La metodología está pendiente de ratificación
académica conjunta.
La [visualización analítica](docs/hitos-8.md) genera figuras reproducibles con Seaborn a partir
de las versiones Gold verificadas, con datos de trazado y pies de figura.

El [registro de hitos](docs/milestones.md) es la referencia del estado actual.
Las pruebas habituales usan datos sintéticos. Los originales y las
publicaciones con BDG2 real se conservan localmente, fuera de Git.

## Organización del código

El código se agrupa por responsabilidad en `src/tfm_lakehouse/ingestion/`,
`selection/`, `comparison/`, `silver/`, `gold/` y `visualization/`. La configuración, Spark y las
herramientas compartidas permanecen en la raíz del paquete. Las pruebas siguen
la misma organización, con los fixtures comunes en `tests/fixtures/`.

## Entorno verificado

Ubuntu 26.04.1 LTS en WSL2, Python 3.11.17, OpenJDK 17,
PySpark 3.5.7, delta-spark 3.3.3 y uv 0.13.0.
La evaluación técnica registró OpenJDK 17.0.21.1; el entorno anterior registró 17.0.20.1. Las versiones fijadas de Spark y Delta se han mantenido.

Ejecutar estos comandos en **Ubuntu/WSL**, desde la raíz del repositorio.
Si uv no está en PATH: `export PATH="$HOME/.local/bin:$PATH"`.

```bash
# Solo si todavía no existe .venv:
uv venv --python 3.11.17

# Dependencias exactas verificadas y paquete local:
uv pip install --python .venv/bin/python -r requirements.lock -e .
uv pip check --python .venv/bin/python

.venv/bin/python -m tfm_lakehouse check-environment --report data/checks/environment/check-001.json
env -u TFM_REAL_CONFIG .venv/bin/python -m pytest -q -m "not real_data and not performance"
```

La primera sesión Spark descarga los JAR de Delta desde Maven; se necesita Java 17
y acceso de red o la caché Ivy preparada. La configuración usa el mismo intérprete
para driver y workers sin modificar la configuración global del sistema.
La suite sintética verifica consultas Git de solo lectura y no inicializa
repositorios. Para comprobar Spark/Delta sin descargas ni cambios en la caché
histórica, utilizar el [perfil temporal con JAR locales](docs/hitos-1-2.md).

`--report` solo admite un JSON nuevo directamente en `data/checks/environment/`,
desde la raíz del proyecto. Se rechazan archivos existentes y enlaces; para repetir
la comprobación, elegir otro nombre. El antiguo `data/checks/environment.json` y
las evidencias previas se conservan intactos: no se trasladan ni se sobrescriben.
Sin `--report`, la comprobación mantiene su salida por consola.

## Demostración sintética de Bronze

```bash
.venv/bin/python -m tfm_lakehouse ingest-bronze --config config/bronze.synthetic.toml
.venv/bin/python -m tfm_lakehouse ingest-bronze --config config/bronze.synthetic.toml
.venv/bin/python -m tfm_lakehouse inspect-bronze --config config/bronze.synthetic.toml
```

Cada carga conserva **4 filas de electricidad, 2 de metadatos y 3 de meteorología**,
incluidos los duplicados presentes en los fixtures. La segunda sustituye el snapshot
completo de cada fuente. Salidas: `data/lakehouse/synthetic/bronze/`.
Estos conteos corresponden a pruebas de software con datos inventados.

Cada ejecución satisfactoria publica las versiones Delta exactas de sus tablas.
`inspect-bronze` consulta ese conjunto completo; si una recarga falla, recupera
la ejecución compatible anterior e indica esta circunstancia. Las escrituras
Delta siguen siendo transaccionales por tabla, no por el conjunto.

## Ejecución integral sintética

Desde la raíz del proyecto, con el entorno `.venv` y Java 17 disponible en
`/usr/bin` o `/bin`:

```bash
env -u TFM_REAL_CONFIG .venv/bin/tfm-lakehouse run --config config/synthetic.toml
```

La configuración indica las fuentes inventadas, sus SHA-256, el contrato
analítico, la raíz de salida, el directorio temporal de cada ejecución, los
JAR locales de Spark/Delta y la política de recursos. Las rutas relativas se
resuelven desde el TOML. `spark.jars` indica un directorio con los tres JAR
ya disponibles y verificados por huella. Este comando arranca Spark sin
descargar artefactos. Cada ejecución reserva un directorio nuevo. Si se
publica el conjunto completo de diez productos, devuelve su identificador,
la ruta del manifiesto y su SHA-256.

El flujo integral requiere un gestor `systemd --user` accesible, cgroup v2
con controladores de memoria y tareas, `memory.peak` y eventos de memoria
jerárquicos, Landlock ABI 3 o posterior y el sistema de archivos local de
la reserva. Se ejecuta con el usuario del repositorio, sin `sudo`, cuenta
dedicada ni montajes adicionales. Se confía en el operador, el código y el
gestor de usuario. La interferencia deliberada del titular del mismo UID
queda fuera del perímetro. Landlock restringe las escrituras de la carga y
sus descendientes a los destinos y temporales de la ejecución.

El límite provisional de calibración sintética es **5 GiB** con intercambio
desactivado, aviso efectivo al **70 %**, parada al **80 %** y margen de
admisión de **1 GiB**. Se aplican **20 GiB** de campaña, **2 GiB** de uso
temporal, mínimos libres de **25 GiB** y **3 GiB** y plazos de **1.800 s** por
operación y **28.800 s** por campaña. La comprobación de almacenamiento
incluye `/tmp` y el directorio de trabajo temporal de la carga. Una
intervención de memoria, un fallo de aplicación o la falta de contadores y
evidencia de vaciado impiden la aceptación. El RSS detallado queda fuera del
flujo habitual.

La política `local-user-service-v1` queda identificada en el manifiesto
v3. Las publicaciones v1 y v2 conservan sus propios verificadores y se
seleccionan mediante su identidad y huella de confianza. El ciclo de vida del servicio de usuario se ha
comprobado sin JVM. La ejecución integral sintética y su contraste están documentados en el expediente de validación. [Contrato histórico de ejecución protegida](docs/ejecucion-protegida.md).

`bronze_min_partitions = 2`, en la sección `[spark]`, se aplica a las fuentes
sintéticas con al menos dos filas. En este ejemplo solo los metadatos cumplen
esa condición. Electricidad y meteorología tienen una sola fila cada una.
Para acreditar una lectura multifichero hay que contrastar los Parquet que
leyó Spark con el inventario activo de la versión Delta seleccionada. El
catálogo conserva diez productos, sin IQR ni los dos Gold energéticos.

## Pruebas sintéticas por etapa

1. Prepara el [entorno local](#entorno-verificado) y comprueba Java, Spark y
   Delta con `check-environment`; elige un nombre de informe nuevo.
2. Ejecuta los comandos de ingesta e inspección anteriores con
   `config/bronze.synthetic.toml`. El informe identifica el `run_id` Bronze y
   las versiones Delta publicadas.
3. La [guía de publicación Silver](docs/hitos-5.md#uso-de-la-api-de-publicación)
   muestra el orquestador Silver → IQR y las llamadas por separado. El fixture
   de la demostración Bronze tiene dos columnas eléctricas. El perfil integral
   usa un fixture distinto con las 16 columnas requeridas.
4. Al leer una pareja compatible, `pending` significa que aún no hay IQR;
   `not_accepted` indica que se publicó, pero algún edificio no superó la
   aceptación por población o cobertura. No equivale a un fallo de publicación.
   Consulta las coberturas y
   señales por edificio en la guía de publicación Silver. Ninguna anotación cambia las mediciones.

## Incorporar BDG2

El mismo comando admite el perfil integral de los dieciséis edificios.
Prepara `config/bdg2.toml`, excluido de Git, a partir de la
[plantilla real](config/bdg2.example.toml). Mantén las ubicaciones previstas de
los tres CSV y del inventario bajo la raíz de la variante original. Sustituye
los valores vacíos o a cero por los SHA-256, tamaños y límite revisados.
El ejecutor contrasta el inventario con los originales por bloques
y mantiene las entradas fuera de la raíz de salida. Cada intento usa una
reserva nueva. La política real exige un límite de memoria aprobado para
esa ejecución. El límite de 5 GiB corresponde a calibración sintética.

Con la autorización expresa de ambos autores, usa el SHA-256 del TOML
revisado, que vincula fuentes, destinos, contrato y política de recursos:

```bash
TFM_REAL_CONFIG="$PWD/config/bdg2.toml" \
TFM_REAL_EXECUTION_SHA256="$SHA256_APROBADO" \
.venv/bin/tfm-lakehouse run --config config/bdg2.toml
```

| Capa | Productos del perfil real |
| --- | --- |
| Bronze | `bronze_electricity`, `bronze_metadata`, `bronze_weather` |
| Silver | `electrical`, `iqr`, `contextual_capture`, `contextual`, `weather_capture`, `weather` |
| Gold | `energy_periods`, `energy_profiles`, `weather_observations`, `weather_coverage` |

Silver abre todos los Parquet activos de la versión Bronze fijada y comprueba
su identidad antes y después del consumo. El perfil fija los bytes de
`Europe/London` y reproduce los estados históricos sin recurso de
`US/Central`, `US/Eastern` y `US/Mountain`, aunque el entorno actual los pueda
resolver. Conserva las etiquetas y el calendario nominal. El manifiesto v3
registra el catálogo, las versiones, las dependencias y la evidencia de zona.

Autoriza la visualización por separado. El comando toma los cuatro Gold de
una ejecución real aceptada mediante su ID y SHA-256 de confianza y usa una
reserva nueva. Extrae los CSV con la misma política de servicio de usuario y
el límite de memoria aprobado para esa ejecución. Tras cerrar Spark, contrasta
los resultados con la referencia analítica retenida y genera el portafolio.
La evidencia registra las huellas de los artefactos y la procedencia de Gold.

```bash
.venv/bin/python -m tfm_lakehouse.visualization from-execution \
  --execution-id "$ID_ACEPTADO" --manifest-sha256 "$SHA256_MANIFIESTO" \
  --run "$ID_NUEVO_PORTAFOLIO"
```

Las pruebas sin JVM cubren configuración e identidades. Una ejecución real aceptada y su portafolio se contrastaron posteriormente. La ratificación académica conjunta está pendiente. Véase [reproducibilidad y cierre](docs/hitos-12.md).

### Ingesta Bronze por separado

Los datos originales no se incluyen ni se descargan automáticamente. Consultar la
[guía técnica](docs/hitos-1-2.md) y adaptar
[config/bronze.example.toml](config/bronze.example.toml) a la procedencia real.
Los comandos siguientes son plantillas: una ejecución real requiere autorización
expresa y revisión previa de las rutas de entrada, salida y sus efectos.
La configuración espera electricidad, metadatos y meteorología en su disposición
original bajo `data/raw/bdg2/data/`. Para usar solo las dos primeras fuentes, omitir
`sources.weather` en el TOML.

Desde **PowerShell**, sustituir la ruta de ejemplo por la ubicación del repositorio
dentro de Ubuntu/WSL y ejecutar cada comando `wsl` en una sola línea:

```powershell
$RepositoryWslPath = '/ruta/al/repositorio/tfm-lakehouse'
wsl -d Ubuntu --cd $RepositoryWslPath -- .venv/bin/python -m tfm_lakehouse ingest-bronze --config config/bronze.example.toml
wsl -d Ubuntu --cd $RepositoryWslPath -- .venv/bin/python -m tfm_lakehouse inspect-bronze --config config/bronze.example.toml
```

Fuentes: [repositorio oficial](https://github.com/buds-lab/building-data-genome-project-2),
[publicación v1.0 en Zenodo](https://zenodo.org/records/3887306) y
[artículo de referencia](https://doi.org/10.1038/s41597-020-00712-x).

## Documentación

- [Reproducibilidad, evidencias y cierre académico](docs/hitos-12.md).
- [Arquitectura, contratos, configuración y comandos](docs/hitos-1-2.md).
- [Plan de hitos técnicos y *milestones* de GitHub](docs/milestones.md).
- [Caracterización eléctrica y metadatos](docs/h03-2-characterization.md).
- [Meteorología y diagnóstico temporal](docs/h03-3-weather-timezones.md).
- [Electricidad Silver, calidad e IQR versionado](docs/hitos-5.md).
- [Metadatos, contexto y diagnóstico meteorológico](docs/hitos-6.md).
- [Definiciones preparadas para los 12 *milestones*](docs/github-milestones.json).
- [Fixtures sintéticos](tests/fixtures/README.md).
