# Ejecución sintética con contención protegida

Este documento describe la política histórica del manifiesto v2 y el
lanzador que conservan sus consumidores. El flujo estándar nuevo usa un
[servicio local de usuario](../README.md#ejecución-integral-sintética)
con una política operativa propia.

La publicación integral admite un manifiesto de ejecución en versión 2 para
el perfil sintético meteorológico. Exige que la aplicación termine con código
cero, verifique los diez productos y concilie sus dependencias exactas.
También exige evidencia positiva de contención, cumplimiento de límites y
recogida. El coordinador vincula por SHA-256 el candidato, la autorización
de lanzamiento, la identidad de la unidad y las observaciones operativas
antes de promover el conjunto una sola vez.

El punto de entrada de este perfil protegido es
`launch_execution(campaign, workload_user="cuenta_dedicada")`. La cuenta
debe existir, carecer de acceso de inicio de sesión y tener un único grupo
primario. Debe estar reservada para la carga y mantenerse fuera de otros
servicios. La llamada sin ese parámetro conserva el protocolo de sesión
para los llamadores existentes. Un fallo de lanzamiento protegido impide
la promoción y deja el expediente disponible para el diagnóstico.

El coordinador se ejecuta con el usuario propietario de la reserva. El
gestor de sistema crea una *slice* transitoria y arranca una unidad dentro
de ella con identidad distinta, sin delegación ni capacidades y con acceso
restringido a las interfaces de gestión. El proceso verifica la vista de
trabajo y espera la autorización del coordinador antes de arrancar Spark.
Para concederla, el coordinador corrobora el PID principal, la invocación,
la pertenencia al cgroup y los límites efectivos del kernel. Tras la salida,
la *slice* sigue disponible para conservar los contadores de memoria y
comprobar desde fuera que está vacía. La evidencia de aceptación se
escribe fuera del área de escritura de la unidad.

La unidad conserva las rutas canónicas mediante un montaje con UID y GID
remapeados de la reserva sintética. Las entradas, las bibliotecas fijadas,
el código, el propietario de la reserva y el expediente del coordinador
se presentan en solo lectura. Los submontajes de escritura se limitan a
los resultados, temporales y registros propios de la carga. Los permisos
del árbol original siguen siendo privados. El coordinador comprueba que
el `/tmp` privado de la unidad tiene el mismo dispositivo e identificador
de sistema de archivos que el `/tmp` que mide.

El lanzamiento requiere cgroup v2 con controladores de memoria y tareas,
un gestor systemd de sistema, un sistema de archivos y una versión de
`mount` que admitan el remapeo de identificadores y un entorno Python, Java,
Spark y Delta local ya disponible. La administración puntual se limita a
crear, detener y descargar las unidades propias y a montar y desmontar
la vista temporal de la reserva. Requiere autenticación explícita. El
gestor, el kernel, la cuenta del coordinador y el código local forman
parte de la frontera de confianza. La prueba acotada acreditó el mecanismo
de cgroup. El montaje de la reserva y la ejecución protegida de Spark
quedan pendientes de validación en el entorno autorizado.

## Política de recursos

La primera política del perfil protegido fija `memory.max` en **5 GiB**,
`memory.swap.max` en **0** y un margen de admisión provisional de **1 GiB**.
El coordinador comprueba la capacidad de la máquina virtual Linux y de
cada ancestro finito antes de liberar la carga. Durante la ejecución se
mantienen el aviso al **70 %** y la parada al **80 %**. Con el límite
provisional, el cociente del propio grupo alcanza esos umbrales a 3,5 y
4 GiB de memoria cargada. Una intervención del límite, un OOM, contadores
obligatorios ausentes o la falta de confirmación de recogida impiden
aceptar la ejecución, incluso cuando el proceso principal devuelve cero.

Se conservan los límites de **20 GiB** de campaña y **2 GiB** de uso del
sistema de archivos temporal, los mínimos libres de **25 GiB** y **3 GiB**
y los plazos de **1.800 s** por operación y **28.800 s** por campaña.
La muestra de almacenamiento mide bloques asignados y capacidad disponible.
El presupuesto de memoria se ha aprobado para calibración sintética. Su
suficiencia para procesar BDG2 real sigue sin evaluar.

La memoria cargada al cgroup incluye memoria anónima, caché y cargos del
kernel. El RSS agregado muestreado suma residentes de los procesos
observados y puede contabilizar páginas compartidas varias veces. El
manifiesto registra por métrica la definición, unidad, fuente, cobertura,
validez, motivo y elegibilidad. El RSS es auxiliar y parcial. Su ausencia
no impide aceptar una carga con evidencia de seguridad completa. Las
comparaciones requieren definiciones y políticas compatibles.

## Lectura histórica

El selector comprueba el SHA-256 de confianza antes de aplicar el
verificador de la versión correspondiente. Revalida el manifiesto y las
dependencias antes y después del consumo. La generación A conserva su
manifiesto original en versión 1 y sirve de referencia de conciliación
lógica. Su política operativa sigue siendo la de su ejecución histórica.
Los candidatos rechazados conservan su clasificación.
