En primer lugar antes de proceder con la explicación del "Primer Análisis OLAP", me gustaría mostrar el proceso completo que se realizó para llegar a los resultados de esta última tarea para que esta sea tenida en cuenta como una nueva iteración y ser considerada como una nueva entrega de la semana 5.

## Perfilamiento de Datos
A continuación se relaciona el link donde podrá ser visualizado el perfilamiento de los datos con los análisis faltantes en la anterior entrega:

https://github.com/majobaqueroj26/Recursos/wiki/S2-Resultados-calidad-de-datos

## Diagrama Multidimensional
Con los datos suministrados por parte de Infraestructura Visible y entendiendo el proceso de negocio como el registro de vuelos el diagrama multidimensional propuesto se presenta a continuación: 

![Modelo Dimensional](https://github.com/majobaqueroj26/Recursos/blob/main/DiagramaMultidimensionalETL1.png "Diagrama Modelo Dimensional")

###  Tabla de Hechos
Del anterior modelo se puede observar una tabla de hechos: Registro Aeropuertos, la cual se relaciona directamente con el proceso de negocio descrito por la junta directiva de Infraestructura Visible. Asimismo se defino 5 medidas claves para responder las preguntas de negocios: número de vuelos, número de pasajeros, número de sillas, carga ofrecida y carga a bordo 

El anterior modelo contiene una tabla de hechos que representan el procesos de negocios descritos por la junta directiva de Infraestructura Visible: Registro de Vuelos. Para el caso de la tabla de hechos, su llave primaria en idVuelo, la cual identifica cada uno de los vuelos como unicos. 

### Dimensiones

Asimismo se compone de tres dimensiones: Trayecto, Registro Aeropuerto y Fecha. En cada una de las tablas creadas se cuentan con llaves primarias: idRuta, sigla y idFecha y llaves foráneas tales como origen, destino y idFechaConstruccion.  También se puede observar tanto los atributos de cada uno de las dimensiones (tipoVuelo, tipoTrafico, cargaOfrecida, cargaBordo, año, mes, nombre, categoría, departamento y municipio) como sus medidas (numeroVuelos, numeroPasajeros, numeroSillas). La propuesta anteriormente descrita se dise;o de acuerdo a la información proporcionada en las bases de datos.csv proporcionadas por el negocio relacionadas con las características de los vuelos y aeropuertos, así como también se tuvo en consideración las preguntas planteadas por el mismo. Es así que en este modelo se encontraran solas las dimensiones, atributos y medidas necesarias para realizar los análisis solicitados. 

En particular, la dimensión Trayecto es una tabla puente que conecta la relación entre las tablas de hechos que permite manejar fácilmente las relaciones de muchos a muchos.

##  Proceso ETL
##  Análisis OLAP
Parte 1. Descripción del proceso (Describir el proceso que siguió para construir el análisis OLAP seleccionado, incluir los retos que tuvo que afrontar y las decisiones más importantes que tuvo que tomar)
Una vez con los datos cargados a SQL Server, se procede con la construcción del cubo OLAP el cual se desarrolló por medio de la herramienta Visual Studio a partir del modelo multidimensional implementado anteriormente en el proceso ETL. Teniendo en cuenta lo anterior y con la creación de un cubo OLAP que nos permitirá realizar los análisis correspondientes, llegamos a las siguientes conclusiones:




Parte 2. Objetivos de la organización soportados por los análisis (Explicar cómo el resultado del análisis soporta los objetivos de la organización. En este punto debe definir la empresa u organización a la que le está realizando el análisis)
Parte 3. Decisiones del analista (Describir dos decisiones o acciones que puede tomar un analista en el negocio con la información brindada en el análisis implementado)
Parte 4. Nuevo análisis OLAP (Enunciar un nuevo análisis que es posible realizar con el OLAP construido)