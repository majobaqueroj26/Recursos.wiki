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

Teniendo en cuanta esto, se crearon 4 archivo tipo csv que nos permitió continuar con el proceso ETL. A continuación se adjunta archivo con el código ejecutado para esta etapa del proceso:

https://github.com/majobaqueroj26/Recursos/blob/main/Data_Profiling%2BETL.ipynb

#### Carga
El cargue de la información se realizó directamente desde la herramienta SQL Server, dado que se contaba con la información desde archivos csv. Este proceso se puede definir como interativo, pues cada vez que se intentaba hacer un cargue de la información, se validaba que los datos subieran correctamente a la herramienta. De no ser así, se debía volver al inicio del proceso de cargue para asegurar que la información se cargará correctamente. 

##  Análisis OLAP
#### Parte 1. Descripción del proceso
Una vez con los datos cargados a SQL Server, se procedió con la construcción del cubo OLAP el cual se desarrolló por medio de la herramienta Visual Studio a partir del modelo multidimensional implementado anteriormente en el proceso ETL. Teniendo en cuenta lo anterior y con la creación de un cubo OLAP que nos permitirá realizar los análisis correspondientes, llegamos a las siguientes conclusiones:

![Sillas Desaprovechada](https://github.com/majobaqueroj26/Recursos/blob/main/Sillas%20Desaprovechadas.png "Sillas Desaprovechadas")

De la anterior gráfica, que resulta de realizar un análisis OLAP construyendo una gráfica que nos permitiera saber el número de sillas desaprovechadas en 47 meses desde enero del 2010 a diciembre del 2013 que se construye a partir de la resta entre número de sillas menos número de pasajeros, se puede observar que los datos se comportan constantes durante todo el periodo de tiempo, evidenciando que para el segundo semestre de todos los años esta tendencia parece disminuir significativamente, lo cual tiene sentido con el hecho de que para esta segunda mitad del año se tiene periodo de vacaciones y semana de receso lo cual incrementa la venta de vuelos. Asimismo se evidencia un baja del desaprovechamiento del número de sillas en la segunda mitad del primer semestre dado que para la última semana del mes de marzo y la primeras de abril es cuando se presenta semana santa. En la siguiente gráfica, se puede ver con mayor claridad lo anteriormente mencionado:

![Sillas Desaprovechada](https://github.com/majobaqueroj26/Recursos/blob/main/Sillas%20Desaprovechadas%202.jpeg "Sillas Desaprovechadas")

El reto más grande afrontado en el desarrollo de este análisis, fue definir correctamente el modelo dimensional con las tablas de hechos, dimensiones, atributos y medidas correctas ya que es a partir de ahí que se desencadena todos los procesos posteriores que darán como resultado los análisis que satisfagan las preguntas de negocio. Sin un adecuado modelo, será problemático la implementación de análisis que realmente generen valor a la empresa pues al diseñar un modelo errado, esto contribuirá a análisis errados que distorsionen los datos y genere una toma de decisiones que no contribuya a la estrategia de negocio. Asimismo, es prioritario definir adecuadamente las relaciones entre las diferentes tablas ya que estas darán el análisis OLAP adecuado integrando diferentes fuentes de datos que permitan obtener analisis mucho mas amplios y profundos. 

#### Parte 2. Objetivos de la organización soportados por los análisis
Este tipo de análisis contribuye en gran medida a los objetivos de negocio pues a partir de estos los tomadores de decisiones, en este caso la junta directiva de Infraestructura Visible, tendrán como insumo para una toma de decisiones enfocada en la estrategia de negocio contribuyendo al cumplimiento de los objetivos trazados por la empresa. Por ejemplo, en este caso, un posible objetivo podría ser que se quiera incrementar el número de ventas en los periodos donde hay más asiento desaprovechados con el fin de maximizar las utilidades de la empresa y adquirir un diferencial respecto a su competencia. 

####  Parte 3. Decisiones del analista
Un analista está en la capacidad de decir cuales son las variables que debe implementar en su modelo para realizar los respectivos análisis. Tambien estara en la capacidad de definir el criterio de como eliminar el sesgo de los datos atípicos y faltantes para que dichos análisis sean certeros y le permitan a los tomadores de decisiones tener un espectro del comportamiento de variables claves del negocio a través del tiempo.  

#### Parte 4. Nuevo análisis OLAP
Un posible análisis OLAP podría estar orientado en entender este mismo comportamiento por departamento y municipio, ya que allí se podría identificar en detalle como el número de sillas vendidas se comporta por región. Teniendo esta segmentación, los tomadores de decisiones podrían implementar estrategia de acuerdo a la región y estas podrían ser más efectivas que un análisis por todas las regiones. Asimismo, se podría implementar un análisis relacionado con las ventas por aerolínea, entender cuáles son las empresas que tienen mayores ventas por región. Otro posible análisis, podría estar relacionado con el número de vuelos por aeropuerto y poder observar si las características de los aeropuertos como tamaño, tipo de aeródromo, etc, influye en la venta de sillas. 
