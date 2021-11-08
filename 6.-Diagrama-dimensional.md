## Diagrama Modelo Dimensional
Con los datos suministrados en los archivos .csv que caracterizan los vuelos y los aeropuertos, a continuación se presenta el modelo dimensional propuesto que se diseñó teniendo en cuenta los procesos de negocio y las preguntas que se han formulado los directivos de Infraestructura Visible:

![Modelo Dimensional](https://github.com/majobaqueroj26/Recursos/blob/main/Diagrama_Dimensional.png "Diagrama Modelo Dimensional")

El anterior modelo contiene dos tablas de hechos que representan los dos procesos de negocios descritos por la junta directiva de Infraestructura Visible: Registro de Vuelos y Registro de Aeropuertos. Asimismo se compone de tres dimensiones: Trayecto, Región y Fecha. En cada una de las tablas creadas se encuentran tanto llaves primarias como por ejemplo idTrayecto, idRegion y idFecha, llaves foráneas tales como origen, destino y idFechaConstruccion.  También se puede observar tanto los atributos de cada uno de las dimensiones (tipoVuelo, tipoTrafico, cargaOfrecida, cargaBordo, año, mes, nombre, categoría, departamento y municipio) como sus medidas (numeroVuelos, numeroPasajeros, numeroSillas). La propuesta anteriormente descrita se dise;o de acuerdo a la información proporcionada en las bases de datos.csv proporcionadas por el negocio relacionadas con las características de los vuelos y aeropuertos, así como también se tuvo en consideración las preguntas planteadas por el mismo. Es así que en este modelo se encontraran solas las dimensiones, atributos y medidas necesarias para realizar los análisis solicitados. 

En particular, la dimensión Trayecto es una tabla puente que conecta la relación entre las tablas de hechos que permite manejar fácilmente las relaciones de muchos a muchos.

