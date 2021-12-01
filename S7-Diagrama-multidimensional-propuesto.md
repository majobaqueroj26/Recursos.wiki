## Modelo multidimensional propuesto incluyendo la nueva fuente de datos: Accidentes e Incidentes Graves

Posteriormente se crearon los modelos a partir de la metodología “snowflake” para la información contenida en la tabla para convertirla en una tabla de hechos que relaciona sus dimensiones con las dimensiones del modelo previo (de semanas anteriores). Quedando por tanto un modelo con dos tablas de hechos relacionados a partir de sus dimensiones.

Este proceso incluyó actualizar para el modelo una nueva tabla de hechos **“HechoAccidentes”** con todos los atributos útiles anteriormente perfilados y analizados.

Las nuevas asociaciones para la tabla de hechos **“HechoAccidentes”** consiste en relacionar el atributo  **“idEquipo”** con su homónimo en la dimensión **“Equipo”**. 

![Modelo Dimensional](https://github.com/majobaqueroj26/Recursos/blob/main/ModeloDimensionalFuenteNueva.png "Diagrama Modelo Dimensional")