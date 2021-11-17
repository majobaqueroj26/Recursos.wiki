En primer lugar antes de proceder con la explicación del "Primer Análisis OLAP", me gustaría mostrar el proceso completo que se realizó para llegar a los resultados de esta última tarea para que esta sea tenida en cuenta como una nueva iteración y ser considerada como una nueva entrega de la semana 4.

## Perfilamiento de Datos
A continuación se relaciona el link donde podrá ser visualizado el perfilamiento de los datos con los análisis faltantes en la anterior entrega:

https://github.com/majobaqueroj26/Recursos/wiki/S2-Resultados-calidad-de-datos

## Diagrama Multidimensional
Con los datos suministrados por parte de Infraestructura Visible y entendiendo el proceso de negocio como el registro de vuelos el diagrama multidimensional propuesto se presenta a continuación: 

![Modelo Dimensional](https://github.com/majobaqueroj26/Recursos/blob/main/DiagramaMultidimensionalETL1.png "Diagrama Modelo Dimensional")

###  Tabla de Hechos
Del anterior modelo se puede observar una tabla de hechos: Registro Aeropuertos, la cual se relaciona directamente con el proceso de negocio descrito por la junta directiva de Infraestructura Visible. Asimismo se defino 5 medidas claves para responder las preguntas de negocios: número de vuelos, número de pasajeros, número de sillas, carga ofrecida y carga a bordo. Por su parte las llaves contenidas en esta tabla son: idVuelo (key primary), idFecha (foreing key de la dimensión Fecha), idRuta (foreing key de la dimensión Trayecto). Asimismo  los atributos definidos son: tipo de equipo, tipo de vuelo, tipo de tráfico y empresa. 

### Dimensiones
Asimismo el modelo se compone de tres dimensiones: Trayecto, Registro Aeropuerto y Fecha. 

#### Trayecto
Llaves
- id Ruta: tipo string - llave primaria

Atributos:
- Origen: tipo string
- Destino: tipo string

#### Fecha
Llaves
- id Fecha: tipo string - llave primaria

Atributos:
- Año: tipo int
- Mes: tipo int

#### Registro Aeropuerto
Llaves
- Sigla: tipo string - llave primaria
- id Fecha de Construcción: tipo string - llave foránea

Atributos:
- Nombre del Aeropuerto: tipo string
- Categoria: tipo string
- Tipo: tipo string
- Departamento: tipo string
- Municipio: tipo string
- Latitud: tipo float
- Longitud: tipo float
- Propietario: tipo string
- Longitud de Pista: tipo int
- Ancho de Pista: tipo int
- PBMO: tipo int
- Elevación: tipo int

La propuesta anteriormente descrita se diseñó de acuerdo a la información proporcionada en las bases de datos .csv proporcionadas por el negocio relacionadas con las características de los vuelos y aeropuertos, así como también se tuvo en consideración las preguntas planteadas por el mismo que satisfacen dichos análisis. 

##  Proceso ETL
Teniendo en cuenta lo anterior, se procede con el proceso ETL el cual consiste en extraer, transformar y cargar los datos. 

### Descripción del proceso de ETL propuesto
#### Extracción
Dado que los datos fueron entregados en archivos csv, se realizó un cargue de los datos de manera local, es decir se importaron directamente en el ambiente jupyter para posteriormente ser limpiados y transformado. 

#### Transformación
Con el perfilamiento de datos ya construido e identificando las posibles variables que debían ser eliminadas y completadas, se procedió con la implementación de la estrategias mencionadas en este paso (perfilamiento de datos) para realizar la limpieza adecuada de los datos. Una vez con unas bases consistentes y completas, se realizaron las tablas correspondientes al modelo multidimensional: Registro Vuelos, Trayecto Vuelo, Registro Aeropuertos y Fechas en formato csv. Allí, se crearon las respectiva llaves primarias de cada una de las tablas ya mencionadas para poder relacionarlas adecuadamente. 

Para el caso de trayecto Vuelo, se creó el id Ruta concatenando los atributos origen y destino. Para el caso de Registro Aeropuertos, no se tuvo que hacer procesos adicionales, aparte de eliminar sus duplicados para la variable sigla, pues esta contiene la información única de la característica más actualizada del aeropuerto. Para la dimensión Fecha se creo una tabla con datos externos la cual contiene en uno de sus campos el año y el mes concatenados por un guión, dado que son los atributos que más nos interesan en los análisis, desde el periodo 1900-1 hasta 2050-12 con el fin de tener un rango de fechas lo suficientemente amplio para su relacionamiento. Por último, desde la herramienta SQL Server se creó la llave primaria de la tabla de chos id Vuelo la cual se compone del número 100 incrementando en uno en uno para distinguir cada uno de los vuelos como registros únicos. 

Teniendo en cuanta esto, se crearon 4 archivo tipo csv que nos permitió continuar con el proceso ETL. 

#### Carga
El cargue de la información se realizó directamente desde la herramienta SQL Server, dado que se contaba con la información desde archivos csv. Este proceso se puede definir como interativo, pues cada vez que se intentaba hacer un cargue de la información, se validaba que los datos subieran correctamente a la herramienta. De no ser así, se debía volver al inicio del proceso de cargue para asegurar que la información se cargará correctamente. 

### Ejemplos de las filas que tienen las dimensiones y tablas de hecho creadas
### Adaptación del tablero de control creado previamente para que tome los datos de la base de datos creada y poblada

##  Análisis OLAP
Parte 1. Descripción del proceso (Describir el proceso que siguió para construir el análisis OLAP seleccionado, incluir los retos que tuvo que afrontar y las decisiones más importantes que tuvo que tomar)
Una vez con los datos cargados a SQL Server, se procedió con la construcción del cubo OLAP el cual se desarrolló por medio de la herramienta Visual Studio a partir del modelo multidimensional implementado anteriormente en el proceso ETL. Teniendo en cuenta lo anterior y con la creación de un cubo OLAP que nos permitirá realizar los análisis correspondientes, llegamos a las siguientes conclusiones:

![Sillas Desaprovechada](https://github.com/majobaqueroj26/Recursos/blob/main/Sillas%20Desaprovechadas.png "Sillas Desaprovechadas")

De la anterior gráfica, que resulta de realizar un análisis OLAP construyendo una gráfica que nos permitiera saber el número de sillas desaprovechadas en 47 meses desde enero del 2010 a diciembre del 2013 que se construye a partir de la resta entre número de sillas menos número de pasajeros, se puede observar que los datos se comportan constantes durante todo el periodo de tiempo, evidenciando que para el segundo semestre de todos los años esta tendencia parece disminuir significativamente, lo cual tiene sentido con el hecho de que para esta segunda mitad del año se tiene periodo de vacaciones y semana de receso lo cual incrementa la venta de vuelos. Asimismo se evidencia un baja del desaprovechamiento del número de sillas en la segunda mitad del primer semestre dado que para la última semana del mes de marzo y la primeras de abril es cuando se presenta semana santa. En la siguiente gráfica, se puede ver con mayor claridad lo anteriormente mencionado:

![Sillas Desaprovechada](https://github.com/majobaqueroj26/Recursos/blob/main/Sillas%20Desaprovechadas%202.jpeg "Sillas Desaprovechadas")


Parte 2. Objetivos de la organización soportados por los análisis (Explicar cómo el resultado del análisis soporta los objetivos de la organización. En este punto debe definir la empresa u organización a la que le está realizando el análisis)
Parte 3. Decisiones del analista (Describir dos decisiones o acciones que puede tomar un analista en el negocio con la información brindada en el análisis implementado)
Parte 4. Nuevo análisis OLAP (Enunciar un nuevo análisis que es posible realizar con el OLAP construido)