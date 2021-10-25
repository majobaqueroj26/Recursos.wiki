##  Perfilamiento de Datos - Infraestructura Visible Transporte Aéreo

###  Descripción del perfilamiento de datos y análisis

Infraestructura Visible es una iniciativa sin ánimo de lucro de la Universidad de Los Andes que tiene como objetivo recolectar, analizar y centralizar información de diferentes entes gubernamentales sobre la infraestructura actual y futura del país. El objetivo del trabajo conjunto entre el Centro de Datos e Infraestructura Visible es comenzar a realizar investigaciones sobre el impacto de las inversiones en infraestructura sobre los indicadores socioeconómicos a nivel nacional, regional y local. Para el desarrollo del proyecto, el foco de análisis se centrará en los datos relacionados con el transporte aéreo donde tenemos disponible dos bases de datos: 1) referente información acerca de los aeropuertos y sus principales características y 2) relacionado con datos históricos de los vuelos realizados.

Para esto se ha realizado un trabajo de Data Profiling en donde como primera medida se ha realizado una exploración y examinación de los datos encontrando lo siguiente:

### Base aeropuertos.csv

* Variables: las variables y los tipos de cada una de ellas se pueden encontrar en la siguiente tabla

|  Variable              |  Tipo        | Descripción                                                                               |
| ---------------------- | ------------ | ----------------------------------------------------------------------------------------- |
| \_c0                   |  IntegerType | Código formado por grupos de tres letras que designan a cada aeropuerto de Colombia       |
| sigla                  |  StringType  | Código IATA (International Air Transport Association)                                     |
| iata                   |  StringType  | Nombre del aeropuerto o aeródromo                                                         |
| nombre                 |  StringType  | Municipio en el cual se ubica el aeropuerto o aeródromo                                   |
| municipio              |  StringType  | Departamento en el cual se ubica el aeropuerto o aeródromo                                |
| departamento           |  StringType  | Categoría del aeropuerto o aeródromo                                                      |
| categoria              |  StringType  | Latitud en la cual se encuentra ubicado el aeropuerto                                     |
| latitud                |  DoubleType  | Longitud en la cual se encuentra ubicado el aeropuerto                                    |
| longitud               |  DoubleType  | Propietario del aeropuerto o aeródromo                                                    |
| propietario            |  StringType  | Explotador del aeropuerto o aeródromo                                                     |
| explotador             |  StringType  | Longitud medida en metros de la pista                                                     |
| longitud\_pista        |  DoubleType  | Ancho medido en metros de la pista                                                        |
| ancho\_pista           |  DoubleType  | Peso bruto máximo operacional (PBMO)                                                      |
| pbmo                   |  StringType  | Orientación del aeropuerto o aeródromo                                                    |
| elevacion              |  DoubleType  | Elevación del aeropuerto o aeródromo                                                      |
| resolucion             |  StringType  | Número de resolución de construcción del aeropuerto o aeródromo                           |
| fecha\_construccion    |  StringType  | Fecha en la que se construyó el aeropuerto o aeródromo                                    |
| fecha\_vigencia        |  StringType  | Fecha de vigencia de funcionamiento del aeropuerto o aeródromo                            |
| clase                  |  StringType  | Tolerabilidad del riesgo del aeropuerto o aeródromo                                       |
| tipo                   |  StringType  | Uso se que le da al aeropuerto o aeródromo                                                |
| numero\_vuelos\_origen |  StringType  | Número total de vuelos cuyo origen es el aeropuerto o aeródromo del último año registrado |
| gcd\_departamento      |  IntegerType | Código departamental en el cual se encuentra ubicado el establecimiento                   |
| gcd\_municipio         |  IntegerType | Código municipal en el cual se encuentra ubicado el establecimiento                       |

* Número de registros: se pueden encontrar 292 registros

* Características de las variables numéricas: teniendo en cuenta que hay variables que son de tipo STRING y que debería ser INTEGER, se realizó el respectivo cambio obteniendo el siguiente análisis

| summary | latitud | longitud | longitud\_pista | ancho\_pista | pbmo   |          elevacion | resolucion | clase | numero\_vuelos\_origen |  gcd\_departamento |      gcd\_municipio |
| ------- | ------- | -------- | --------------- | ------------ | ------ | ------------------ | ---------- | ----- | ---------------------- | ------------------ | ------------------- |
|count | 292      | 292      | 292             | 292          | 237    | 292                | 292        | 0     | 221                    | 292                | 292                 |
|mean | 5,5     | \-73,2   | 962             | 18           | 5.683  | 1.073              | NaN        |  null | 185.576                | 63                 | 63.342              |
|stddev | 2,4     | 2,3      | 540             | 10           | 9.669  | 1.581              | NaN        |  null | 312.190                | 27                 | 27.463              |
|min | \-0,8   | \-81,7   | 200             | 10           | 400    | 0                  | 2          |  null | 1                      | 5                  | 5.031               |
| 25%     | 4,2     | \-74,9   | 700             | 10           | 2.000  | 357                | NaN        |  null | 51                     | 50                 | 50.001              |
| 50%     | 5,3     | \-73,1   | 800             | 15           | 2.000  | 594                | NaN        |  null | 5.850                  | 73                 | 73.275              |
| 75%     | 6,8     | \-71,6   | 1.200           | 20           | 4.500  | 870                | NaN        |  null | 240.331                | 85                 | 85.250              |
|max | 13,4    | \-67,1   | 3.800           | 75           | 63.196 | 9.740              | nan        |  null | 1.804.153              | 99                 | 99.773              |

* Características de las variables categóricas: 

| Variable   | # Categorías|
| ---------- | --- |
|sigla | 212|
|iata | 62|
|nombre | 206|
|municipio | 122|
|departamento | 30|
|categoria | 4|
|propietario | 121|
|explotador | 103|
|tipo | 4|

* Datos vacíos: a continuación se presenta una tabla con el número de datos vacíos por cada una de las variables del archivo aeropuertos.csv

| Variable               | #nan|
| ---------------------- | --- |
| \_c0                   | 0   |
| sigla                  | 0   |
| iata                   | 209 |
| nombre                 | 0   |
| municipio              | 0   |
| departamento           | 0   |
| categoria              | 0   |
| latitud                | 0   |
| longitud               | 0   |
| propietario            | 3   |
| explotador             | 0   |
| longitud\_pista        | 0   |
| ancho\_pista           | 0   |
| pbmo                   | 0   |
| elevacion              | 0   |
| resolucion             | 6   |
| fecha\_construccion    | 0   |
| fecha\_vigencia        | 221 |
| clase                  | 0   |
| tipo                   | 0   |
| numero\_vuelos\_origen | 71  |
| gcd\_departamento      | 0   |
| gcd\_municipio         | 0   |

 ### Base vuelos.csv

* Variables: las variables y los tipos de cada una de ellas se pueden encontrar en la siguiente tabla

|  Variable       |  Tipo        | Descripción                                                                           |
| --------------- | ------------ | ------------------------------------------------------------------------------------- |
| ano             |  IntegerType | Año en el cual se registró el dato                                                    |
| mes             |  IntegerType | Mes en el cual se registró el dato                                                    |
| origen          |  StringType  | Sigla IATA del aeropuerto donde se origina el trayecto                                |
| destino         |  StringType  | Sigla IATA del aeropuerto donde termina el trayecto                                   |
| tipo\_equipo    |  StringType  | Código del tipo de avión utilizado para realizar el trayecto                          |
| tipo\_vuelo     |  StringType  | Tipo de operación realizada entre ciudades (e.g., R, T)                               |
| trafico         |  StringType  | Tipo de tráfico (e.g, Internacional, nacional)                                        |
| empresa         |  StringType  | Nombre comercial de la empresa (Aerolínea)                                            |
| vuelos          |  StringType  | Número de vuelos realizados en el mes especificado                                    |
| sillas          |  StringType  | Número total de asientos de pasajeros disponibles para la venta                       |
| carga\_ofrecida |  DoubleType  | Capacidad de carga total disponible para el transporte de carga y correo              |
| pasajeros       |  StringType  | Número de pasajeros cuyo transporte le genera una remuneración comercial a la empresa |
| carga\_bordo    |  DoubleType  | Carga total transportada que le genera una remuneración comercial a la empresa        |

* Número de registros: se pueden encontrar 67.599 registros

* Características de las variables numéricas: teniendo en cuenta que hay variables que son de tipo STRING y que debería ser INTEGER, se realizó el respectivo cambio obteniendo el siguiente análisis

| summary | vuelos | sillas | carga\_ofrecida | pasajeros | carga\_bordo |
| ------- | ------ | ------ | --------------- | --------- | ------------ |
|   count | 66.017 | 63.582 | 67.599          | 64.116    | 67.599       |
|    mean | 14     | 1.133  | 46.758          | 912       | 5.326        |
|  stddev | 40     | 4.468  | 230.667         | 3.614     | 23.416       |
|     min | 1      | 0      | 0               | 0         | 0            |
| 25%     | 1      | 0      | 0               | 2         | 0            |
| 50%     | 2      | 0      | 0               | 8         | 110          |
| 75%     | 9      | 240    | 9.000           | 184       | 1.335        |
|     max | 2.004  | 79.925 | 7.361.385       | 65.195    | 1.062.015    |

* Características de las variables categóricas:

| Variable   | # Categorías|
| ---------- | --- |
|origen|  111|
|destino|  110|
|tipo_equipo|  7|
|tipo_vuelo|  4|
|trafico|  2|
|empresa|  71|

* Datos vacíos: a continuación se presenta una tabla con el número de datos vacíos por cada una de las variables del archivo vuelos.csv

| Variable        | #nan|
| --------------- | ---- |
| ano             | 0    |
| mes             | 0    |
| origen          | 0    |
| destino         | 0    |
| tipo\_equipo    | 0    |
| tipo\_vuelo     | 0    |
| trafico         | 894  |
| empresa         | 0    |
| vuelos          | 1.582 |
| sillas          | 4.017 |
| carga\_ofrecida | 0    |
| pasajeros       | 3.483 |
| carga\_bordo    | 0    |

###  Resultado de calidad de datos

De las anteriores descripciones y análisis realizados, se puede decir que a nivel de calidad de los datos se tienen los siguientes análisis:

### Aeropuertos
 * Completitud por tabla:

| Variable               | #nan | Completitud |
| ---------------------- | ---- | ----------- |
| \_c0                   | 0    | 100,0%      |
| sigla                  | 0    | 100,0%      |
| iata                   | 209  | 28,4%       |
| nombre                 | 0    | 100,0%      |
| municipio              | 0    | 100,0%      |
| departamento           | 0    | 100,0%      |
| categoria              | 0    | 100,0%      |
| latitud                | 0    | 100,0%      |
| longitud               | 0    | 100,0%      |
| propietario            | 3    | 99,0%       |
| explotador             | 0    | 100,0%      |
| longitud\_pista        | 0    | 100,0%      |
| ancho\_pista           | 0    | 100,0%      |
| pbmo                   | 0    | 100,0%      |
| elevacion              | 0    | 100,0%      |
| resolucion             | 6    | 97,9%       |
| fecha\_construccion    | 0    | 100,0%      |
| fecha\_vigencia        | 221  | 24,3%       |
| clase                  | 0    | 100,0%      |
| tipo                   | 0    | 100,0%      |
| numero\_vuelos\_origen | 71   | 75,7%       |
| gcd\_departamento      | 0    | 100,0%      |
| gcd\_municipio         | 0    | 100,0%      |

Teniendo en cuenta que el ideal es tener el 100% de los datos, de la anterior tabla se puede concluir que las variables que con un porcentaje bajo de completitud son: iata (28,4%) y fecha_vigencia (24,3%). Esto nos indica debemos aplicar alguna metodología para completar los datos faltantes. Sin embargo, tanto para la variable IATA como para la FECHA DE VIGENCIA, utilizar alguna de estas metodologías no sería de mucha utilidad pues se cuenta con muy pocos datos que nos puedan indicar un comportamiento o tendencia para estas variables. Es así que la propuesta sería eliminar preliminarmente estas variables. En el caso de las variables propietarios (99%), resolución (97,9%) y numero_vuelos_origen (75,7%) podría aplicarse sin ningún problema alguna de las metodologías de completitud tales como eliminar las filas con los datos faltantes, caso de las variable PROPIETARIOS y RESOLUCIÓN, dado que el número de datos que hace falta no es significativo y para el caso de NÚMERO DE VUELOS ORIGEN, los datos faltantes podrían completarse con el promedio de los datos. 

### Vuelos
 * Completitud por tabla:

| Variable        | #nan | Completitud |
| --------------- | ---- | ----------- |
| ano             | 0    | 100,0%      |
| mes             | 0    | 100,0%      |
| origen          | 0    | 100,0%      |
| destino         | 0    | 100,0%      |
| tipo\_equipo    | 0    | 100,0%      |
| tipo\_vuelo     | 0    | 100,0%      |
| trafico         | 894  | 98,7%       |
| empresa         | 0    | 100,0%      |
| vuelos          | 1582 | 97,7%       |
| sillas          | 4017 | 94,1%       |
| carga\_ofrecida | 0    | 100,0%      |
| pasajeros       | 3483 | 94,8%       |
| carga\_bordo    | 0    | 100,0%      |

De la anterior tabla se puede concluir que las variables que tienen un completitud inferior al 100% son: tráfico (98,7%), vuelos (97,7%), sillas (94,1%) y pasajeros (94,8%). Esto nos indica que al igual que en la data de aeropuertos, debemos aplicar alguna metodología para completar los datos faltantes. En este caso las variables tienen suficientes datos para aplicar metodologías de completitud relacionadas con el promedio, el máximo o el mínimo de los datos. 

 * Correctitud: del perfilamiento de datos, es posible concluir que se debe hacer varios correcciones de los datos. Una de ellas es hacer el cambio del tipo de aquellas que son string pero deben ser tenidas en cuenta como integer. Asimismo, de los análisis de completitud se sabe que debemos normalizar los datos faltantes para poder tener mejores resultados de los análisis. Por otro lado debemos revisar que no haya duplicidad en registros, en caso tal que si se encuentran debería ser eliminados. Para el caso de datos atípicos también es posible realizar una limpieza de ellos, pues esto generaría análisis erróneos de los datos.

###  Justificación análisis basados en tableros control 

Es posible concluir que con las bases de datos analizadas y con la correcta aplicación de metodologías de completitud y correctitud podríamos desarrollar un tablero de control con herramientas tales como Power Bi donde nos permita resolver preguntas de negocio que generen valor. También es posible relacionar las bases con la llave SIGLA para obtener una mejor perspectiva de los datos y realizar análisis integrando las dos fuentes de datos. 