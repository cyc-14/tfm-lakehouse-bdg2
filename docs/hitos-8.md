# Hito 8 — Consultas y visualización analítica

H08 materializa un portafolio descriptivo para OE5 y OE7 a partir de las
cuatro tablas Delta v0 de `gold-v1-d1705071767240b383851a522caa1dee`.
La metodología `bdg2-observed-energy-v1` sigue pendiente de ratificación
académica conjunta. Las identidades de entrada, las unidades y los granos
se documentan en [H07](hitos-7.md).

## Consultas y portafolio

PySpark abre cada versión por identidad completa con `read_gold`, aplica
los filtros y limita la extracción a la cardinalidad prevista más una
fila de control. La consulta rechaza grupos duplicados o cardinalidades
inesperadas. Pandas conserva los datos de cada extracción acotada en CSV.
Seaborn dibuja series, barras, mapas de calor y dispersiones. Matplotlib
aplica etiquetas en español y exporta PNG a 300 ppp, SVG y PDF vectorial
con el backend Agg. El proceso de Spark se cierra antes de dibujar.

Cada figura tiene un identificador estable, un pie propuesto para la
memoria y un vínculo a los CSV. El manifiesto relaciona cada extracción
con la consulta, las unidades, la población, la versión y UUID Delta y
su huella SHA-256. El índice local enlaza el portafolio PDF y los formatos
individuales. Los datos y las figuras generadas se conservan fuera de Git.

| Pregunta de trabajo | Figuras principales | Objetivos |
| --- | --- | --- |
| ¿Cómo varía la energía a lo largo del calendario del estudio? | Serie mensual e interanual, serie diaria con cobertura, perfiles por hora, día y mes | OE5, OE7 |
| ¿Cómo difieren los edificios en energía observada y por superficie? | Panel de energía e intensidad por edificio, sensibilidad IQR, cobertura eléctrica | OE5, OE7 |
| ¿Qué observaciones se pueden emparejar con meteorología? | Dispersión de temperatura y energía, cobertura por variable | OE5, OE7 |

Los apéndices pueden incorporar los perfiles horarios de los 16 edificios,
la comparación anual y la energía por emplazamiento con el número de
edificios contribuyentes. Las preguntas proceden de las guías
del repositorio. La redacción de la memoria queda fuera de este trabajo.

## Valores y denominadores

Las series mensual y diaria usan 24 y 731 filas de cohorte. La comparación
de edificios usa sus 16 resultados de estudio o los 32 anuales. Los
perfiles conservan las sumas de energía y los recuentos, y la media
ponderada se obtiene dividiendo la suma por el número de lecturas
elegibles. Las líneas usan `estimator=None` y `errorbar=None` y se
interrumpen en valores ausentes. Las barras tienen una fila comprobada por
grupo, usan una suma de esa única fila y desactivan las barras de error.

La electricidad mantiene la referencia del 95 % y distingue periodos
completos, incompletos a partir de esa referencia, incompletos por debajo
del umbral y periodos sin lecturas. El estudio presenta energía observada
en kWh e intensidad en kWh/m². El perfil expresa kWh por intervalo
elegible. La comparación interanual conserva las 8.784 horas previstas
por edificio de 2016 y las 8.760 de 2017. La sensibilidad IQR muestra la
población principal y la que excluye los atípicos aceptados, con
frecuencia sobre posiciones evaluables. [Semántica de BDG2](https://pmc.ncbi.nlm.nih.gov/articles/PMC7591488/)

La dispersión selecciona enero de 2017 y el primer identificador de
edificio en orden lexicográfico de cada emplazamiento. Cada faceta usa
hasta 744 posiciones nominales. Su rótulo indica las parejas válidas
sobre las lecturas eléctricas elegibles. Los ejes verticales tienen escala
propia para mostrar las observaciones de cada edificio. La cobertura se
calcula por variable sobre las lecturas eléctricas elegibles del mismo
ámbito. Los posibles códigos especiales se cuentan entre las observaciones
asociadas sin valor utilizable.
Las claves de sitio y etiqueta permiten detectar repeticiones entre
edificios.

## Resultados con BDG2 real

El portafolio reúne ocho figuras principales y tres complementarias, con
34 exportaciones gráficas incluido el PDF de once páginas y 15 CSV.
La revisión gráfica verificada `v2` reutiliza esos CSV y conserva la
primera salida.

- La cohorte sumó **16.577.944,91 kWh observados** en 280.352 de 280.704
  posiciones. Se registraron 352 ausencias, 6.114 ceros y cero negativos.
  En 2016 se observaron 8.356.307,36 kWh y en 2017, 8.221.637,54 kWh.
  Las medias por intervalo elegible fueron 59,52 y 58,74 kWh, respectivamente.
- Los máximos mensuales de 2016 y 2017 correspondieron a octubre y marzo.
  La energía diaria observada osciló entre 15.315,50 y 26.743,03 kWh, con
  coberturas de 379 y 384 de 384 posiciones. El perfil horario ponderado
  alcanzó 50,09 kWh por intervalo a las 05:00 y 65,50 kWh a las 20:00.
  El sábado presentó la media semanal más baja, de 56,94 kWh por intervalo.
- Los grupos de emplazamiento reúnen siete edificios en Bull y tres en cada
  uno de los demás sitios. Wallace aportó el 37,10 % de la energía observada.
  Las intensidades del estudio abarcaron de 73,90 a 1.045,19 kWh/m². El
  apéndice de perfiles comparte escala entre quince edificios e identifica
  la escala vertical propia de Wallace.
- Se registraron 5.909 atípicos IQR. Su aporte sumó 132.251,42 kWh. La
  sensibilidad conserva 274.443 lecturas y 16.445.693,49 kWh observados.
  De 11.696 días-edificio, 11.463 fueron completos y 52 quedaron bajo el 95 %.
- Las cuatro facetas de enero de 2017 contienen 2.972 parejas de 2.976
  lecturas elegibles. En el estudio completo, la temperatura del aire
  alcanzó el 99,81 % de cobertura de parejas y la precipitación de 6 h,
  el 2,55 %. Hubo 233 lecturas elegibles sin asociación y 32 rechazadas
  por duplicidad. Las 279.817 parejas de temperatura correspondieron a
  70.048 claves distintas, de las que 70.012 aparecen en varios edificios.

## Reproducción

El entorno usa Python 3.11, PySpark 3.5.7 y Delta 3.3.3. La opción de
visualización fija Seaborn 0.13.2, Matplotlib 3.10.8, Pandas 2.2.3 y
NumPy 1.26.4. El fichero de dependencias bloqueadas conserva también las
versiones transitivas y permite instalar en la misma `.venv`.

```bash
uv pip install --python .venv/bin/python -r requirements.lock
uv pip check --python .venv/bin/python
```

Con una configuración vigente para una salida exclusiva, la orden de
ejecución recibe la ruta de configuración en `TFM_REAL_CONFIG` y la
huella SHA-256 como argumento.

```bash
TFM_REAL_CONFIG="$H08_CONFIG" .venv/bin/python -m tfm_lakehouse.visualization execute \
  --run "$H08_RUN" --grant-sha256 "$H08_GRANT_SHA256"
```

La ruta de lectura usa las cuatro identidades v0 y comprueba esquema,
commit y árbol físico. La revisión gráfica se puede reproducir desde los
CSV verificados, en una salida exclusiva y sin abrir Spark.

```bash
env -u TFM_REAL_CONFIG .venv/bin/python -m tfm_lakehouse.visualization render \
  --run "$H08_RUN" --revision "$H08_REVISION"
```

Las huellas de los archivos versionables de H07 se contrastan con su revisión histórica. Las de las publicaciones y
pruebas retenidas se contrastan con sus archivos vigentes.

## Interpretación y avance

La cohorte incluye edificios `Dormitory` de BDG2 como referencia para un
caso hotelero ficticio. La comparación requiere considerar cobertura,
número de edificios, superficie y duración. El análisis meteorológico
conserva etiquetas nominales y claves repetidas, y se limita a descripciones.
La eficiencia, la causalidad, la sincronización física y las explicaciones
por ocupación o uso exigirían evidencia adicional. Siguen pendientes la corrección de las tres superficies en la memoria,
las etiquetas de zona horaria en trece edificios y la metodología para
ajustes o correlaciones.

H09 aborda integridad y recuperación entre capas. Para H11 queda
disponible la tarea de obtener y contrastar el mes con mayor energía
observada, su cobertura y el efecto de los atípicos en el mismo ámbito.
