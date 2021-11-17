##  Resultado de calidad de datos

De las anteriores descripciones y análisis realizados, se puede decir que a nivel de calidad de los datos se tienen los siguientes análisis:

## Aeropuertos
 ### Análisis de Completitud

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

 ### Fechas
Del perfilamiento de datos se encontró que existen fechas en el campo fecha_construccion que son superiores al 31 de diciembre de 2013, con lo cual dado que los análisis requerido son hasta este periodo, se realizó un filtro que permitiera obtener solo los datos que son menores al 2014 para obtener los periodos de tiempo adecuados. 

 ### Valores Duplicados
También se encontraron siglas duplicadas, lo cual nos indica que existen dos registros por un mismo aeropuerto encontrando que difiere en el campo fecha_contruccion. Es así que para solventar este problema, se puede tomar los valores únicos de los aeropuertos con la última fecha de construcción, eliminando los registros duplicados por sigla y dejando la información de aeropuertos con la última fecha de construcción. 

## Vuelos
 ### Análisis de Completitud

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

De la anterior tabla se puede concluir que las variables que tienen un completitud inferior al 100% son: tráfico (98,7%), vuelos (97,7%), sillas (94,1%) y pasajeros (94,8%). Esto nos indica que al igual que en la data de aeropuertos, debemos aplicar alguna metodología para completar los datos faltantes. En este caso las variables tienen suficientes datos para aplicar metodologías de completitud relacionadas con el promedio, el máximo o el mínimo de los datos. Para este caso para las variables numéricas se tomará el promedio de los datos para realizar la completitud de los datos. 

Para el caso de la variable tráfico que es de tipo string dado que no se tiene mejor información se completa con el valor N (Nacional) ya que es el valor que más se repite.

### Valores Duplicados
Asimismo se elimina valores duplicados, es decir registro completamente idénticos.

 ### Correctitud
Del perfilamiento de datos, es posible concluir que se debe hacer varios correcciones de los datos. Una de ellas es hacer el cambio del tipo de aquellas que son string pero deben ser tenidas en cuenta como integer. Asimismo, de los análisis de completitud se sabe que debemos normalizar los datos faltantes para poder tener mejores resultados de los análisis. Por otro lado debemos revisar que no haya duplicidad en registros, en caso tal que si se encuentran debería ser eliminados. Para el caso de datos atípicos también es posible realizar una limpieza de ellos, pues esto generaría análisis erróneos de los datos.