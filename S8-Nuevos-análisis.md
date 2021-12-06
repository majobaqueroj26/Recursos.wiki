A continuacion se presenta el proceso ETL realizado:

# Proceso ETL final 
```python
import warnings
warnings.filterwarnings('ignore')
warnings.simplefilter('ignore')
import pandas as pd

from pyspark.sql.functions import year, month, dayofmonth
from pyspark.sql import Window
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql import functions
from pyspark.sql.types import StructType
from pyspark import SparkContext, SparkConf, SQLContext
from pyspark.sql.types import FloatType, IntegerType, DateType, StringType, DoubleType,BinaryType
from pyspark.sql.functions import udf, isnan, when, count, col, coalesce, lit, avg, mean, concat, concat_ws
```


```python
spark_context = SparkContext()
sql_context = SQLContext(spark_context)
spark = sql_context.sparkSession
spark.sparkContext.setLogLevel("WARN")
```

    WARNING: An illegal reflective access operation has occurred
    WARNING: Illegal reflective access by org.apache.spark.unsafe.Platform (file:/Users/tefy/opt/miniconda3/envs/modelos_esta/lib/python3.8/site-packages/pyspark/jars/spark-unsafe_2.12-3.2.0.jar) to constructor java.nio.DirectByteBuffer(long,int)
    WARNING: Please consider reporting this to the maintainers of org.apache.spark.unsafe.Platform
    WARNING: Use --illegal-access=warn to enable warnings of further illegal reflective access operations
    WARNING: All illegal access operations will be denied in a future release
    Using Spark's default log4j profile: org/apache/spark/log4j-defaults.properties
    Setting default log level to "WARN".
    To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
    21/12/04 15:45:08 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
    21/12/04 15:45:09 WARN Utils: Service 'SparkUI' could not bind on port 4040. Attempting port 4041.


## Perfilamiento y transformación de los datos
### Aeropuertos
Realizaremos un análisis exploratorio del conjunto de datos del archivo vuelos y obtendremos algunas observaciones.


```python
aeropuertos = spark.read.load("aeropuertosEtapa3.csv", format = "csv", sep = ",", inferSchema = "true", header = "true")
```

### Tipos de las variables del dataframe


```python
aeropuertos.printSchema()
```

    root
     |-- sigla: string (nullable = true)
     |-- iata: string (nullable = true)
     |-- nombre: string (nullable = true)
     |-- municipio: string (nullable = true)
     |-- departamento: string (nullable = true)
     |-- categoria: string (nullable = true)
     |-- latitud: double (nullable = true)
     |-- longitud: double (nullable = true)
     |-- propietario: string (nullable = true)
     |-- explotador: string (nullable = true)
     |-- longitud_pista: double (nullable = true)
     |-- ancho_pista: double (nullable = true)
     |-- pbmo: double (nullable = true)
     |-- elevacion: double (nullable = true)
     |-- resolucion: string (nullable = true)
     |-- fecha_construccion: string (nullable = true)
     |-- fecha_vigencia: string (nullable = true)
     |-- clase: string (nullable = true)
     |-- tipo: string (nullable = true)
     |-- numero_vuelos_origen: double (nullable = true)
     |-- gcd_departamento: integer (nullable = true)
     |-- gcd_municipio: integer (nullable = true)
     |-- Ano: integer (nullable = true)
    



```python
aeropuertos.toPandas()
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>sigla</th>
      <th>iata</th>
      <th>nombre</th>
      <th>municipio</th>
      <th>departamento</th>
      <th>categoria</th>
      <th>latitud</th>
      <th>longitud</th>
      <th>propietario</th>
      <th>explotador</th>
      <th>...</th>
      <th>elevacion</th>
      <th>resolucion</th>
      <th>fecha_construccion</th>
      <th>fecha_vigencia</th>
      <th>clase</th>
      <th>tipo</th>
      <th>numero_vuelos_origen</th>
      <th>gcd_departamento</th>
      <th>gcd_municipio</th>
      <th>Ano</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>7FO</td>
      <td>None</td>
      <td>LA ISLA</td>
      <td>Puerto Gaitán</td>
      <td>Meta</td>
      <td>Aeródromo</td>
      <td>4.4211</td>
      <td>-71.6271</td>
      <td>LA ISLA Y EL ROSARIO S.A.</td>
      <td>LA CEIBA S.A.</td>
      <td>...</td>
      <td>538.0</td>
      <td>1325,000</td>
      <td>2015-06-05</td>
      <td>2018-06-11</td>
      <td>1A</td>
      <td>Fumigación</td>
      <td>2.0</td>
      <td>50</td>
      <td>50568</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>1</th>
      <td>7FO</td>
      <td>None</td>
      <td>LA ISLA</td>
      <td>Puerto Gaitán</td>
      <td>Meta</td>
      <td>Aeródromo</td>
      <td>4.4211</td>
      <td>-71.6271</td>
      <td>LA ISLA Y EL ROSARIO S.A.</td>
      <td>LA CEIBA S.A.</td>
      <td>...</td>
      <td>538.0</td>
      <td>1325,000</td>
      <td>2015-06-05</td>
      <td>2018-06-11</td>
      <td>1A</td>
      <td>Fumigación</td>
      <td>2.0</td>
      <td>50</td>
      <td>50568</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>2</th>
      <td>7FU</td>
      <td>None</td>
      <td>LA ESCONDIDA</td>
      <td>Puerto Gaitán</td>
      <td>Meta</td>
      <td>Aeródromo</td>
      <td>4.6108</td>
      <td>-71.1935</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>COSARGO S.A.S.</td>
      <td>...</td>
      <td>564.0</td>
      <td>1843,000</td>
      <td>2013-04-26</td>
      <td>2016-05-07</td>
      <td>1A</td>
      <td>Aerocivil</td>
      <td>24.0</td>
      <td>50</td>
      <td>50568</td>
      <td>2014</td>
    </tr>
    <tr>
      <th>3</th>
      <td>7FU</td>
      <td>None</td>
      <td>LA ESCONDIDA</td>
      <td>Puerto Gaitán</td>
      <td>Meta</td>
      <td>Aeródromo</td>
      <td>4.6108</td>
      <td>-71.1935</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>COSARGO S.A.S.</td>
      <td>...</td>
      <td>564.0</td>
      <td>1843,000</td>
      <td>2013-04-26</td>
      <td>2016-05-07</td>
      <td>1A</td>
      <td>Aerocivil</td>
      <td>24.0</td>
      <td>50</td>
      <td>50568</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>4</th>
      <td>7FU</td>
      <td>None</td>
      <td>LA ESCONDIDA</td>
      <td>Puerto Gaitán</td>
      <td>Meta</td>
      <td>Aeródromo</td>
      <td>4.6108</td>
      <td>-71.1935</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>COSARGO S.A.S.</td>
      <td>...</td>
      <td>564.0</td>
      <td>1843,000</td>
      <td>2013-04-26</td>
      <td>2016-05-07</td>
      <td>1A</td>
      <td>Público</td>
      <td>12.0</td>
      <td>50</td>
      <td>50568</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>1456</th>
      <td>EET</td>
      <td>None</td>
      <td>EL ESCOBAL</td>
      <td>Ibagué</td>
      <td>Tolima</td>
      <td>Aeródromo</td>
      <td>4.3956</td>
      <td>-75.0708</td>
      <td>INVERSIONES AGROPECUARIAS DOIMA</td>
      <td>SANIDAD VEGETAL CRUZ</td>
      <td>...</td>
      <td>2450.0</td>
      <td>401,000</td>
      <td>2014-01-31</td>
      <td>2017-03-07</td>
      <td>1A</td>
      <td>Privado</td>
      <td>0.0</td>
      <td>73</td>
      <td>73001</td>
      <td>2018</td>
    </tr>
    <tr>
      <th>1457</th>
      <td>LJB</td>
      <td>None</td>
      <td>EL BORREGO</td>
      <td>La Jagua de Ibirico</td>
      <td>Cesar</td>
      <td>Aeródromo</td>
      <td>9.5851</td>
      <td>-73.4519</td>
      <td>DRUMMOND LTD.</td>
      <td>DRUMMOND LTD.</td>
      <td>...</td>
      <td>253.0</td>
      <td>5388,000</td>
      <td>2014-10-28</td>
      <td>None</td>
      <td>3C</td>
      <td>Privado</td>
      <td>2112.0</td>
      <td>20</td>
      <td>20400</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1458</th>
      <td>LJB</td>
      <td>None</td>
      <td>EL BORREGO</td>
      <td>La Jagua de Ibirico</td>
      <td>Cesar</td>
      <td>Aeródromo</td>
      <td>9.5851</td>
      <td>-73.4519</td>
      <td>DRUMMOND LTD.</td>
      <td>DRUMMOND LTD.</td>
      <td>...</td>
      <td>253.0</td>
      <td>5388,000</td>
      <td>2014-10-28</td>
      <td>None</td>
      <td>3C</td>
      <td>Fumigación</td>
      <td>2219.0</td>
      <td>20</td>
      <td>20400</td>
      <td>2018</td>
    </tr>
    <tr>
      <th>1459</th>
      <td>YPL</td>
      <td>None</td>
      <td>CIENAGA</td>
      <td>Yopal</td>
      <td>Casanare</td>
      <td>Aeródromo</td>
      <td>5.2481</td>
      <td>-72.8686</td>
      <td>ALVARO MALAVER</td>
      <td>SER.FUM.AER.CAS-SFA</td>
      <td>...</td>
      <td>609.0</td>
      <td>4216,000</td>
      <td>2014-08-06</td>
      <td>2017-09-04</td>
      <td>1A</td>
      <td>Aerocivil</td>
      <td>51.0</td>
      <td>85</td>
      <td>85001</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1460</th>
      <td>YPL</td>
      <td>None</td>
      <td>CIENAGA</td>
      <td>Yopal</td>
      <td>Casanare</td>
      <td>Aeródromo</td>
      <td>5.2481</td>
      <td>-72.8686</td>
      <td>ALVARO MALAVER</td>
      <td>SER.FUM.AER.CAS-SFA</td>
      <td>...</td>
      <td>609.0</td>
      <td>4216,000</td>
      <td>2014-08-06</td>
      <td>2017-09-04</td>
      <td>1A</td>
      <td>Aerocivil</td>
      <td>57.0</td>
      <td>85</td>
      <td>85001</td>
      <td>2018</td>
    </tr>
  </tbody>
</table>
<p>1461 rows × 23 columns</p>
</div>



### Forma de los datos


```python
print(f'row_number: {aeropuertos.count()} ,', f'columns_number: {len(aeropuertos.columns)}')
```

    row_number: 1461 , columns_number: 23


### Análisis de la fuente de datos

### Análisis valores NaN
Verificar los valores perdidos NAN en cada columna del dataframe.

**Aeropuertos**: Como podemos verificar en el DataFrame de aeropuertos la columna de 

* pbmo: 238 valores nulos
* propietario: 10 valores nulos
* idFechaVigencia: 1083
* iata: 1138
* resolución: 19

Ya que **iata y fecha** vigencia tienen aproximadamente mas del 70% de sus datos en valores nulos, se procede a tomar la decisión de elimas estas variables.


```python
aeropuertos.toPandas().isnull().sum()
```




    sigla                      0
    iata                    1138
    nombre                     0
    municipio                  0
    departamento               0
    categoria                  0
    latitud                    0
    longitud                   0
    propietario               10
    explotador                 0
    longitud_pista             0
    ancho_pista                0
    pbmo                     238
    elevacion                  0
    resolucion                19
    fecha_construccion         0
    fecha_vigencia          1083
    clase                      0
    tipo                       0
    numero_vuelos_origen       0
    gcd_departamento           0
    gcd_municipio              0
    Ano                        0
    dtype: int64



### Selección de datos

A partir de los objetivos del análisis y el modelo propuesto, se selecciona las variables o columnas a tener en cuenta.


```python
aeropuertos = aeropuertos.selectExpr('sigla','fecha_construccion as idFechaConstruccion',
                                  'nombre as nombreAeropuerto', 'categoria','tipo', 'departamento','municipio',
                                  'latitud','longitud','propietario','longitud_pista as longitudPista',
                                  'ancho_pista as anchoPista', 'pbmo','elevacion', 'Ano as ano_flag')
```


```python
dfaeropuertos = aeropuertos.toPandas()
dfaeropuertos.info()

```

    <class 'pandas.core.frame.DataFrame'>
    RangeIndex: 1461 entries, 0 to 1460
    Data columns (total 15 columns):
     #   Column               Non-Null Count  Dtype  
    ---  ------               --------------  -----  
     0   sigla                1461 non-null   object 
     1   idFechaConstruccion  1461 non-null   object 
     2   nombreAeropuerto     1461 non-null   object 
     3   categoria            1461 non-null   object 
     4   tipo                 1461 non-null   object 
     5   departamento         1461 non-null   object 
     6   municipio            1461 non-null   object 
     7   latitud              1461 non-null   float64
     8   longitud             1461 non-null   float64
     9   propietario          1451 non-null   object 
     10  longitudPista        1461 non-null   float64
     11  anchoPista           1461 non-null   float64
     12  pbmo                 1223 non-null   float64
     13  elevacion            1461 non-null   float64
     14  ano_flag             1461 non-null   int32  
    dtypes: float64(6), int32(1), object(8)
    memory usage: 165.6+ KB


### Revisión valores duplicados y eliminación



```python
dfaeropuertos = dfaeropuertos.drop_duplicates()
dfaeropuertos.duplicated().sum()
```




    0



### Número de ano_flag y distribución


```python
print('Total de ano_flag unicas', len(dfaeropuertos.ano_flag.unique()))
pd.DataFrame(dfaeropuertos['ano_flag'].value_counts()).join(dfaeropuertos['ano_flag'].value_counts(normalize=True), lsuffix='_')
```

    Total de ano_flag unicas 5






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>ano_flag_</th>
      <th>ano_flag</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>2015</th>
      <td>299</td>
      <td>0.204654</td>
    </tr>
    <tr>
      <th>2016</th>
      <td>299</td>
      <td>0.204654</td>
    </tr>
    <tr>
      <th>2017</th>
      <td>299</td>
      <td>0.204654</td>
    </tr>
    <tr>
      <th>2018</th>
      <td>299</td>
      <td>0.204654</td>
    </tr>
    <tr>
      <th>2014</th>
      <td>265</td>
      <td>0.181383</td>
    </tr>
  </tbody>
</table>
</div>



### Número de sigla y distribución


```python
print('Total de sigla unicas', len(dfaeropuertos.sigla.unique()))
pd.DataFrame(dfaeropuertos['sigla'].value_counts()).join(dfaeropuertos['sigla'].value_counts(normalize=True), lsuffix='_')
```

    Total de sigla unicas 298





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>sigla_</th>
      <th>sigla</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>CUC</th>
      <td>10</td>
      <td>0.006845</td>
    </tr>
    <tr>
      <th>9LX</th>
      <td>5</td>
      <td>0.003422</td>
    </tr>
    <tr>
      <th>ALV</th>
      <td>5</td>
      <td>0.003422</td>
    </tr>
    <tr>
      <th>AGY</th>
      <td>5</td>
      <td>0.003422</td>
    </tr>
    <tr>
      <th>AGU</th>
      <td>5</td>
      <td>0.003422</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>7IH</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
    <tr>
      <th>7IG</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
    <tr>
      <th>7IF</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
    <tr>
      <th>7IE</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
    <tr>
      <th>7FO</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
  </tbody>
</table>
<p>298 rows × 2 columns</p>
</div>




```python
dfaeropuertos[dfaeropuertos['sigla']=='BAQ']
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>sigla</th>
      <th>idFechaConstruccion</th>
      <th>nombreAeropuerto</th>
      <th>categoria</th>
      <th>tipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>latitud</th>
      <th>longitud</th>
      <th>propietario</th>
      <th>longitudPista</th>
      <th>anchoPista</th>
      <th>pbmo</th>
      <th>elevacion</th>
      <th>ano_flag</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>627</th>
      <td>BAQ</td>
      <td>2015-05-15</td>
      <td>ERNESTO CORTISSOZ</td>
      <td>Internacional</td>
      <td>Privado</td>
      <td>Atlántico</td>
      <td>Barranquilla</td>
      <td>10.8896</td>
      <td>-74.7809</td>
      <td>AEROCIVIL</td>
      <td>3516.0</td>
      <td>75.0</td>
      <td>NaN</td>
      <td>98.0</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>628</th>
      <td>BAQ</td>
      <td>2015-05-15</td>
      <td>ERNESTO CORTISSOZ</td>
      <td>Internacional</td>
      <td>Aerocivil</td>
      <td>Atlántico</td>
      <td>Barranquilla</td>
      <td>10.8896</td>
      <td>-74.7809</td>
      <td>AEROCIVIL</td>
      <td>3842.0</td>
      <td>144.0</td>
      <td>NaN</td>
      <td>98.0</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>1449</th>
      <td>BAQ</td>
      <td>2015-05-15</td>
      <td>ERNESTO CORTISSOZ</td>
      <td>Internacional</td>
      <td>Aerocivil</td>
      <td>Atlántico</td>
      <td>Barranquilla</td>
      <td>10.8896</td>
      <td>-74.7809</td>
      <td>AEROCIVIL</td>
      <td>309.0</td>
      <td>90.0</td>
      <td>NaN</td>
      <td>98.0</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1450</th>
      <td>BAQ</td>
      <td>2015-05-15</td>
      <td>ERNESTO CORTISSOZ</td>
      <td>Internacional</td>
      <td>Aerocivil</td>
      <td>Atlántico</td>
      <td>Barranquilla</td>
      <td>10.8896</td>
      <td>-74.7809</td>
      <td>AEROCIVIL</td>
      <td>141.0</td>
      <td>96.0</td>
      <td>NaN</td>
      <td>98.0</td>
      <td>2018</td>
    </tr>
  </tbody>
</table>
</div>



### Número de nombre de aeropuerto y distribución


```python
print('Total de nombreAeropuerto unicas', len(dfaeropuertos.nombreAeropuerto.unique()))
pd.DataFrame(dfaeropuertos['nombreAeropuerto'].value_counts()).join(dfaeropuertos['nombreAeropuerto'].value_counts(normalize=True), lsuffix='_')
```

    Total de nombreAeropuerto unicas 289






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>nombreAeropuerto_</th>
      <th>nombreAeropuerto</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>SAN FELIPE</th>
      <td>10</td>
      <td>0.006845</td>
    </tr>
    <tr>
      <th>GUSTAVO ROJAS PINILLA</th>
      <td>10</td>
      <td>0.006845</td>
    </tr>
    <tr>
      <th>AGUA BLANCA</th>
      <td>10</td>
      <td>0.006845</td>
    </tr>
    <tr>
      <th>SAN JUAN</th>
      <td>10</td>
      <td>0.006845</td>
    </tr>
    <tr>
      <th>AGUAS CLARAS</th>
      <td>10</td>
      <td>0.006845</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>SAN CARLOS - CA</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
    <tr>
      <th>VILLA VERONICA</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
    <tr>
      <th>LA DALIA</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
    <tr>
      <th>BOSQUES DE LA PRIMAVERA</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
    <tr>
      <th>LA ISLA</th>
      <td>4</td>
      <td>0.002738</td>
    </tr>
  </tbody>
</table>
<p>289 rows × 2 columns</p>
</div>



### Número de Nombre de pbmo y distribución


```python
print('Total de pbmo unicas', len(dfaeropuertos.pbmo.unique()))
pd.DataFrame(dfaeropuertos['pbmo'].value_counts()).join(dfaeropuertos['pbmo'].value_counts(normalize=True), lsuffix='_')
```

    Total de pbmo unicas 40






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>pbmo_</th>
      <th>pbmo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>2000.0</th>
      <td>403</td>
      <td>0.329518</td>
    </tr>
    <tr>
      <th>500.0</th>
      <td>132</td>
      <td>0.107931</td>
    </tr>
    <tr>
      <th>3000.0</th>
      <td>130</td>
      <td>0.106296</td>
    </tr>
    <tr>
      <th>5000.0</th>
      <td>78</td>
      <td>0.063778</td>
    </tr>
    <tr>
      <th>3500.0</th>
      <td>69</td>
      <td>0.056419</td>
    </tr>
    <tr>
      <th>2500.0</th>
      <td>62</td>
      <td>0.050695</td>
    </tr>
    <tr>
      <th>12202.0</th>
      <td>59</td>
      <td>0.048242</td>
    </tr>
    <tr>
      <th>4000.0</th>
      <td>39</td>
      <td>0.031889</td>
    </tr>
    <tr>
      <th>400.0</th>
      <td>25</td>
      <td>0.020442</td>
    </tr>
    <tr>
      <th>4500.0</th>
      <td>20</td>
      <td>0.016353</td>
    </tr>
    <tr>
      <th>33112.0</th>
      <td>15</td>
      <td>0.012265</td>
    </tr>
    <tr>
      <th>5500.0</th>
      <td>15</td>
      <td>0.012265</td>
    </tr>
    <tr>
      <th>1650.0</th>
      <td>15</td>
      <td>0.012265</td>
    </tr>
    <tr>
      <th>25000.0</th>
      <td>10</td>
      <td>0.008177</td>
    </tr>
    <tr>
      <th>5670.0</th>
      <td>10</td>
      <td>0.008177</td>
    </tr>
    <tr>
      <th>2300.0</th>
      <td>10</td>
      <td>0.008177</td>
    </tr>
    <tr>
      <th>4800.0</th>
      <td>10</td>
      <td>0.008177</td>
    </tr>
    <tr>
      <th>12000.0</th>
      <td>10</td>
      <td>0.008177</td>
    </tr>
    <tr>
      <th>10000.0</th>
      <td>9</td>
      <td>0.007359</td>
    </tr>
    <tr>
      <th>6500.0</th>
      <td>9</td>
      <td>0.007359</td>
    </tr>
    <tr>
      <th>800.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>6400.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>63196.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>29000.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>11400.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>4950.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>19000.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>16300.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>1000.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>61100.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>7000.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>19045.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>6000.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>27000.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>3600.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>9500.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>12200.0</th>
      <td>5</td>
      <td>0.004088</td>
    </tr>
    <tr>
      <th>2800.0</th>
      <td>4</td>
      <td>0.003271</td>
    </tr>
    <tr>
      <th>7500.0</th>
      <td>4</td>
      <td>0.003271</td>
    </tr>
  </tbody>
</table>
</div>



### Número de nombre de propietario y distribución


```python
print('Total de propietarios unicus', len(dfaeropuertos.propietario.unique()))
pd.DataFrame(dfaeropuertos['propietario'].value_counts()).join(dfaeropuertos['propietario'].value_counts(normalize=True), lsuffix='_')
```

    Total de propietarios unicus 200






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>propietario_</th>
      <th>propietario</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>AEROCIVIL</th>
      <td>289</td>
      <td>0.199173</td>
    </tr>
    <tr>
      <th>MUNICIPIO</th>
      <td>135</td>
      <td>0.093039</td>
    </tr>
    <tr>
      <th>GOBERNACION</th>
      <td>34</td>
      <td>0.023432</td>
    </tr>
    <tr>
      <th>RESGUARDO INDIGENA</th>
      <td>20</td>
      <td>0.013784</td>
    </tr>
    <tr>
      <th>EFA LTDA.</th>
      <td>10</td>
      <td>0.006892</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>MARTHA L. PAN A.</th>
      <td>4</td>
      <td>0.002757</td>
    </tr>
    <tr>
      <th>LUIS A. SANTOS</th>
      <td>4</td>
      <td>0.002757</td>
    </tr>
    <tr>
      <th>AGROPECUARIA MARIPANATO SAS</th>
      <td>4</td>
      <td>0.002757</td>
    </tr>
    <tr>
      <th>FLORINDA ADAN GARCIA</th>
      <td>4</td>
      <td>0.002757</td>
    </tr>
    <tr>
      <th>JOSE A. REINA P.</th>
      <td>4</td>
      <td>0.002757</td>
    </tr>
  </tbody>
</table>
<p>199 rows × 2 columns</p>
</div>



### Reemplazo y verificación valores nulos

Teniendo en cuenta el mismo análisis anterior y la distribución de los datos se procede a remplazar los valores nulos de la siguiente manera mostrada


```python

dfaeropuertos['pbmo'] = dfaeropuertos['pbmo'].fillna(2000)
dfaeropuertos['propietario'] = dfaeropuertos['propietario'].replace()
dfaeropuertos.isnull().sum()
```




    sigla                  0
    idFechaConstruccion    0
    nombreAeropuerto       0
    categoria              0
    tipo                   0
    departamento           0
    municipio              0
    latitud                0
    longitud               0
    propietario            0
    longitudPista          0
    anchoPista             0
    pbmo                   0
    elevacion              0
    ano_flag               0
    dtype: int64




```python
dfaeropuertos
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>sigla</th>
      <th>idFechaConstruccion</th>
      <th>nombreAeropuerto</th>
      <th>categoria</th>
      <th>tipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>latitud</th>
      <th>longitud</th>
      <th>propietario</th>
      <th>longitudPista</th>
      <th>anchoPista</th>
      <th>pbmo</th>
      <th>elevacion</th>
      <th>ano_flag</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>7FO</td>
      <td>2015-06-05</td>
      <td>LA ISLA</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.4211</td>
      <td>-71.6271</td>
      <td>LA ISLA Y EL ROSARIO S.A.</td>
      <td>1079.0</td>
      <td>19.0</td>
      <td>3000.0</td>
      <td>538.0</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>1</th>
      <td>7FO</td>
      <td>2015-06-05</td>
      <td>LA ISLA</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.4211</td>
      <td>-71.6271</td>
      <td>LA ISLA Y EL ROSARIO S.A.</td>
      <td>1321.0</td>
      <td>38.0</td>
      <td>3000.0</td>
      <td>538.0</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>2</th>
      <td>7FU</td>
      <td>2013-04-26</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.1935</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>2141.0</td>
      <td>17.0</td>
      <td>5000.0</td>
      <td>564.0</td>
      <td>2014</td>
    </tr>
    <tr>
      <th>3</th>
      <td>7FU</td>
      <td>2013-04-26</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.1935</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>3853.0</td>
      <td>5.0</td>
      <td>5000.0</td>
      <td>564.0</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>4</th>
      <td>7FU</td>
      <td>2013-04-26</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Público</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.1935</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>6667.0</td>
      <td>5.0</td>
      <td>5000.0</td>
      <td>564.0</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>1456</th>
      <td>EET</td>
      <td>2014-01-31</td>
      <td>EL ESCOBAL</td>
      <td>Aeródromo</td>
      <td>Privado</td>
      <td>Tolima</td>
      <td>Ibagué</td>
      <td>4.3956</td>
      <td>-75.0708</td>
      <td>INVERSIONES AGROPECUARIAS DOIMA</td>
      <td>215.0</td>
      <td>10.0</td>
      <td>2000.0</td>
      <td>2450.0</td>
      <td>2018</td>
    </tr>
    <tr>
      <th>1457</th>
      <td>LJB</td>
      <td>2014-10-28</td>
      <td>EL BORREGO</td>
      <td>Aeródromo</td>
      <td>Privado</td>
      <td>Cesar</td>
      <td>La Jagua de Ibirico</td>
      <td>9.5851</td>
      <td>-73.4519</td>
      <td>DRUMMOND LTD.</td>
      <td>1217.0</td>
      <td>56.0</td>
      <td>2000.0</td>
      <td>253.0</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1458</th>
      <td>LJB</td>
      <td>2014-10-28</td>
      <td>EL BORREGO</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Cesar</td>
      <td>La Jagua de Ibirico</td>
      <td>9.5851</td>
      <td>-73.4519</td>
      <td>DRUMMOND LTD.</td>
      <td>957.0</td>
      <td>108.0</td>
      <td>2000.0</td>
      <td>253.0</td>
      <td>2018</td>
    </tr>
    <tr>
      <th>1459</th>
      <td>YPL</td>
      <td>2014-08-06</td>
      <td>CIENAGA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Casanare</td>
      <td>Yopal</td>
      <td>5.2481</td>
      <td>-72.8686</td>
      <td>ALVARO MALAVER</td>
      <td>608.0</td>
      <td>10.0</td>
      <td>2000.0</td>
      <td>609.0</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1460</th>
      <td>YPL</td>
      <td>2014-08-06</td>
      <td>CIENAGA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Casanare</td>
      <td>Yopal</td>
      <td>5.2481</td>
      <td>-72.8686</td>
      <td>ALVARO MALAVER</td>
      <td>84.0</td>
      <td>19.0</td>
      <td>2000.0</td>
      <td>609.0</td>
      <td>2018</td>
    </tr>
  </tbody>
</table>
<p>1461 rows × 15 columns</p>
</div>



## Perfilamiento y transformación de los datos
### Vuelos
Realizaremos un análisis exploratorio del conjunto de datos del archivo vuelos y obtendremos algunas observaciones.


```python
vuelos = spark.read.load("vuelosEtapa3.csv", format = "csv", sep = ",", inferSchema = "true", header = "true")
```

    

### Tipos de las variables del dataframe


```python
vuelos.printSchema()
```

    root
     |-- ano: integer (nullable = true)
     |-- mes: integer (nullable = true)
     |-- origen: string (nullable = true)
     |-- destino: string (nullable = true)
     |-- tipo_equipo: string (nullable = true)
     |-- tipo_vuelo: string (nullable = true)
     |-- trafico: string (nullable = true)
     |-- empresa: string (nullable = true)
     |-- vuelos: integer (nullable = true)
     |-- sillas: integer (nullable = true)
     |-- carga_ofrecida: double (nullable = true)
     |-- pasajeros: integer (nullable = true)
     |-- carga_bordo: double (nullable = true)
    



```python
vuelos.toPandas()
```

    





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>ano</th>
      <th>mes</th>
      <th>origen</th>
      <th>destino</th>
      <th>tipo_equipo</th>
      <th>tipo_vuelo</th>
      <th>trafico</th>
      <th>empresa</th>
      <th>vuelos</th>
      <th>sillas</th>
      <th>carga_ofrecida</th>
      <th>pasajeros</th>
      <th>carga_bordo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2016</td>
      <td>11</td>
      <td>BOG</td>
      <td>MDE</td>
      <td>R722</td>
      <td>R</td>
      <td>N</td>
      <td>LAS</td>
      <td>3</td>
      <td>0</td>
      <td>72000.0</td>
      <td>0</td>
      <td>60146.0</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2014</td>
      <td>2</td>
      <td>EOH</td>
      <td>BGA</td>
      <td>JS32</td>
      <td>R</td>
      <td>N</td>
      <td>AEROLINEA DE ANTIOQUIA S.A.</td>
      <td>45</td>
      <td>766</td>
      <td>112220.0</td>
      <td>439</td>
      <td>999.0</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2017</td>
      <td>4</td>
      <td>VDF</td>
      <td>EOH</td>
      <td>C210</td>
      <td>T</td>
      <td>N</td>
      <td>HELI JET SAS</td>
      <td>15</td>
      <td>0</td>
      <td>0.0</td>
      <td>60</td>
      <td>0.0</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2018</td>
      <td>12</td>
      <td>PEI</td>
      <td>EOH</td>
      <td>C303</td>
      <td>T</td>
      <td>N</td>
      <td>HELI JET SAS</td>
      <td>4</td>
      <td>0</td>
      <td>0.0</td>
      <td>3</td>
      <td>0.0</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2018</td>
      <td>12</td>
      <td>LMC</td>
      <td>BOG</td>
      <td>JS32</td>
      <td>T</td>
      <td>N</td>
      <td>SARPA S.A.S</td>
      <td>2</td>
      <td>0</td>
      <td>0.0</td>
      <td>3</td>
      <td>0.0</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>96341</th>
      <td>2016</td>
      <td>12</td>
      <td>MVP</td>
      <td>VVC</td>
      <td>DC3</td>
      <td>R</td>
      <td>N</td>
      <td>ALIANSA</td>
      <td>1</td>
      <td>19</td>
      <td>1400.0</td>
      <td>11</td>
      <td>400.0</td>
    </tr>
    <tr>
      <th>96342</th>
      <td>2016</td>
      <td>12</td>
      <td>MVP</td>
      <td>VVC</td>
      <td>DC3T</td>
      <td>R</td>
      <td>N</td>
      <td>ALIANSA</td>
      <td>7</td>
      <td>133</td>
      <td>23800.0</td>
      <td>100</td>
      <td>1600.0</td>
    </tr>
    <tr>
      <th>96343</th>
      <td>2016</td>
      <td>12</td>
      <td>VVC</td>
      <td>EJA</td>
      <td>DC3T</td>
      <td>R</td>
      <td>N</td>
      <td>ALIANSA</td>
      <td>1</td>
      <td>0</td>
      <td>2150.0</td>
      <td>0</td>
      <td>2150.0</td>
    </tr>
    <tr>
      <th>96344</th>
      <td>2016</td>
      <td>12</td>
      <td>VVC</td>
      <td>MVP</td>
      <td>DC3</td>
      <td>R</td>
      <td>N</td>
      <td>ALIANSA</td>
      <td>1</td>
      <td>10</td>
      <td>1640.0</td>
      <td>10</td>
      <td>1640.0</td>
    </tr>
    <tr>
      <th>96345</th>
      <td>2016</td>
      <td>12</td>
      <td>VVC</td>
      <td>MVP</td>
      <td>DC3T</td>
      <td>R</td>
      <td>N</td>
      <td>ALIANSA</td>
      <td>8</td>
      <td>133</td>
      <td>27490.0</td>
      <td>98</td>
      <td>21950.0</td>
    </tr>
  </tbody>
</table>
<p>96346 rows × 13 columns</p>
</div>



### Forma de los datos


```python
print(f'row_number: {vuelos.count()} ,', f'columns_number: {len(vuelos.columns)}')
```

    row_number: 96346 , columns_number: 13


### Análisis de la fuente de datos

### Análisis valores NaN
Verificar los valores perdidos NAN en cada columna del dataframe.

**Aeropuertos**: Como podemos verificar en el DataFrame de aeropuertos la columna de 

* carga_bordo: 2



```python
vuelos.toPandas().isnull().sum()
```




    ano               0
    mes               0
    origen            0
    destino           0
    tipo_equipo       0
    tipo_vuelo        0
    trafico           0
    empresa           0
    vuelos            0
    sillas            0
    carga_ofrecida    0
    pasajeros         0
    carga_bordo       2
    dtype: int64



### Remover y verificar los valores nulos


```python
vuelos = vuelos.na.drop()
vuelos.toPandas().isnull().sum()
```




    ano               0
    mes               0
    origen            0
    destino           0
    tipo_equipo       0
    tipo_vuelo        0
    trafico           0
    empresa           0
    vuelos            0
    sillas            0
    carga_ofrecida    0
    pasajeros         0
    carga_bordo       0
    dtype: int64



### Verificar y remover valores o filas duplicadas


```python
vuelos.toPandas().duplicated().sum()
```




    0




```python
vuelos = vuelos.dropDuplicates()

```

### Selección de datos

De acuerdo al modelo, se seleccionara las variables o columnas a tener en cuenta


```python
vuelos = vuelos.selectExpr('ano', 'mes','origen','destino', 
                         'tipo_equipo as tipoEquipo','tipo_vuelo as tipoVuelo',
                         'trafico as tipoTrafico','empresa','vuelos as numeroVuelos',
                          'sillas as numeroSillas', 'carga_ofrecida as cargaOfrecida', 
                           'pasajeros as numeroPasajeros','carga_bordo as cargaAbordo'
                         )
```


```python
vuelos.toPandas()
```

    





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>ano</th>
      <th>mes</th>
      <th>origen</th>
      <th>destino</th>
      <th>tipoEquipo</th>
      <th>tipoVuelo</th>
      <th>tipoTrafico</th>
      <th>empresa</th>
      <th>numeroVuelos</th>
      <th>numeroSillas</th>
      <th>cargaOfrecida</th>
      <th>numeroPasajeros</th>
      <th>cargaAbordo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2016</td>
      <td>4</td>
      <td>IBE</td>
      <td>EOH</td>
      <td>C303</td>
      <td>T</td>
      <td>N</td>
      <td>AEROCHARTER ANDINA S.A.S.</td>
      <td>1</td>
      <td>0</td>
      <td>0.0</td>
      <td>0</td>
      <td>0.0</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2010</td>
      <td>4</td>
      <td>MVP</td>
      <td>MIS</td>
      <td>C172</td>
      <td>T</td>
      <td>N</td>
      <td>AEROLINEAS LLANERAS ARALL LTDA.</td>
      <td>2</td>
      <td>0</td>
      <td>0.0</td>
      <td>0</td>
      <td>35.0</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2014</td>
      <td>2</td>
      <td>EOH</td>
      <td>APO</td>
      <td>PA34</td>
      <td>T</td>
      <td>N</td>
      <td>PACIFICA DE AVIACION S.A.S</td>
      <td>10</td>
      <td>0</td>
      <td>0.0</td>
      <td>20</td>
      <td>1000.0</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2010</td>
      <td>5</td>
      <td>BOG</td>
      <td>EYP</td>
      <td>JS41</td>
      <td>R</td>
      <td>N</td>
      <td>EASYFLY S.A</td>
      <td>149</td>
      <td>3407</td>
      <td>0.0</td>
      <td>2391</td>
      <td>0.0</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2012</td>
      <td>10</td>
      <td>CLO</td>
      <td>MDE</td>
      <td>A320</td>
      <td>R</td>
      <td>N</td>
      <td>AVIANCA</td>
      <td>58</td>
      <td>8699</td>
      <td>486238.0</td>
      <td>5976</td>
      <td>1693.0</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>96339</th>
      <td>2016</td>
      <td>2</td>
      <td>BAQ</td>
      <td>RCH</td>
      <td>PA31</td>
      <td>T</td>
      <td>N</td>
      <td>CHARTER DEL CARIBE S.A.</td>
      <td>1</td>
      <td>0</td>
      <td>0.0</td>
      <td>6</td>
      <td>0.0</td>
    </tr>
    <tr>
      <th>96340</th>
      <td>2016</td>
      <td>9</td>
      <td>BAQ</td>
      <td>APO</td>
      <td>PA31</td>
      <td>T</td>
      <td>N</td>
      <td>CHARTER DEL CARIBE S.A.</td>
      <td>1</td>
      <td>0</td>
      <td>0.0</td>
      <td>5</td>
      <td>0.0</td>
    </tr>
    <tr>
      <th>96341</th>
      <td>2016</td>
      <td>7</td>
      <td>UIB</td>
      <td>NQU</td>
      <td>PA34</td>
      <td>T</td>
      <td>N</td>
      <td>LOS HALCONES</td>
      <td>1</td>
      <td>0</td>
      <td>0.0</td>
      <td>1</td>
      <td>0.0</td>
    </tr>
    <tr>
      <th>96342</th>
      <td>2016</td>
      <td>9</td>
      <td>MVP</td>
      <td>VVC</td>
      <td>DC3</td>
      <td>R</td>
      <td>N</td>
      <td>AIR COLOMBIA</td>
      <td>1</td>
      <td>0</td>
      <td>3000.0</td>
      <td>0</td>
      <td>2000.0</td>
    </tr>
    <tr>
      <th>96343</th>
      <td>2016</td>
      <td>10</td>
      <td>VVC</td>
      <td>MVP</td>
      <td>DC3</td>
      <td>R</td>
      <td>N</td>
      <td>AIR COLOMBIA</td>
      <td>2</td>
      <td>0</td>
      <td>6000.0</td>
      <td>0</td>
      <td>3800.0</td>
    </tr>
  </tbody>
</table>
<p>96344 rows × 13 columns</p>
</div>



### Cambio de tipos de variables


```python
vuelos.printSchema()
```

    root
     |-- ano: integer (nullable = true)
     |-- mes: integer (nullable = true)
     |-- origen: string (nullable = true)
     |-- destino: string (nullable = true)
     |-- tipoEquipo: string (nullable = true)
     |-- tipoVuelo: string (nullable = true)
     |-- tipoTrafico: string (nullable = true)
     |-- empresa: string (nullable = true)
     |-- numeroVuelos: integer (nullable = true)
     |-- numeroSillas: integer (nullable = true)
     |-- cargaOfrecida: double (nullable = true)
     |-- numeroPasajeros: integer (nullable = true)
     |-- cargaAbordo: double (nullable = true)
    



```python
vuelos = vuelos.withColumn("numeroVuelos",vuelos["numeroVuelos"].cast(IntegerType()))
vuelos = vuelos.withColumn("numeroSillas",vuelos["numeroSillas"].cast(IntegerType()))
vuelos = vuelos.withColumn("numeroPasajeros",vuelos["numeroPasajeros"].cast(IntegerType()))
vuelos = vuelos.withColumn("cargaOfrecida",vuelos["cargaOfrecida"].cast(IntegerType()))
vuelos = vuelos.withColumn("cargaAbordo",vuelos["cargaAbordo"].cast(IntegerType()))
vuelos = vuelos.withColumn("tipoTrafico",vuelos["tipoTrafico"].cast(StringType()))
```


```python
dfvuelos = vuelos.toPandas()
```

    

### Número de TipoTrafico y distribución


```python
print('Total de tipoTrafico unicos', len(dfvuelos.tipoTrafico.unique()))
pd.DataFrame(dfvuelos['tipoTrafico'].value_counts()).join(dfvuelos['tipoTrafico'].value_counts(normalize=True), lsuffix='_')
```

    Total de tipoTrafico unicos 2






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>tipoTrafico_</th>
      <th>tipoTrafico</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>N</th>
      <td>93225</td>
      <td>0.967626</td>
    </tr>
    <tr>
      <th>I</th>
      <td>3119</td>
      <td>0.032374</td>
    </tr>
  </tbody>
</table>
</div>



### Número de TipoVuelo y distribución


```python
print('Total de tipoVuelo unicos', len(dfvuelos.tipoVuelo.unique()))
pd.DataFrame(dfvuelos['tipoVuelo'].value_counts()).join(dfvuelos['tipoVuelo'].value_counts(normalize=True), lsuffix='_')
```

    Total de tipoVuelo unicos 4






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>tipoVuelo_</th>
      <th>tipoVuelo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>T</th>
      <td>58391</td>
      <td>0.606068</td>
    </tr>
    <tr>
      <th>R</th>
      <td>35209</td>
      <td>0.365451</td>
    </tr>
    <tr>
      <th>A</th>
      <td>1577</td>
      <td>0.016368</td>
    </tr>
    <tr>
      <th>C</th>
      <td>1167</td>
      <td>0.012113</td>
    </tr>
  </tbody>
</table>
</div>



### Número de origen y distribución


```python
print('Total de origen unicos', len(dfvuelos.origen.unique()))
pd.DataFrame(dfvuelos['origen'].value_counts()).join(dfvuelos['origen'].value_counts(normalize=True), lsuffix='_')
```

    Total de origen unicos 484






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>origen_</th>
      <th>origen</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>BOG</th>
      <td>21756</td>
      <td>0.225816</td>
    </tr>
    <tr>
      <th>VVC</th>
      <td>7338</td>
      <td>0.076165</td>
    </tr>
    <tr>
      <th>EYP</th>
      <td>5172</td>
      <td>0.053683</td>
    </tr>
    <tr>
      <th>CLO</th>
      <td>5154</td>
      <td>0.053496</td>
    </tr>
    <tr>
      <th>BAQ</th>
      <td>3940</td>
      <td>0.040895</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>TNU</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
    <tr>
      <th>9CZ</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
    <tr>
      <th>TEB</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
    <tr>
      <th>BIZ</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
    <tr>
      <th>7IB</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
  </tbody>
</table>
<p>484 rows × 2 columns</p>
</div>



### Numero origen segmentado por su tipo de tráfico


```python
pd.DataFrame(dfvuelos[['tipoTrafico','origen']].value_counts())[0:60]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th></th>
      <th>0</th>
    </tr>
    <tr>
      <th>tipoTrafico</th>
      <th>origen</th>
      <th></th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="21" valign="top">N</th>
      <th>BOG</th>
      <td>20695</td>
    </tr>
    <tr>
      <th>VVC</th>
      <td>7334</td>
    </tr>
    <tr>
      <th>EYP</th>
      <td>5170</td>
    </tr>
    <tr>
      <th>CLO</th>
      <td>5071</td>
    </tr>
    <tr>
      <th>BAQ</th>
      <td>3889</td>
    </tr>
    <tr>
      <th>CTG</th>
      <td>2843</td>
    </tr>
    <tr>
      <th>NVA</th>
      <td>2655</td>
    </tr>
    <tr>
      <th>MVP</th>
      <td>2273</td>
    </tr>
    <tr>
      <th>AUC</th>
      <td>2061</td>
    </tr>
    <tr>
      <th>UIB</th>
      <td>2026</td>
    </tr>
    <tr>
      <th>CUC</th>
      <td>1769</td>
    </tr>
    <tr>
      <th>ADZ</th>
      <td>1759</td>
    </tr>
    <tr>
      <th>GYM</th>
      <td>1720</td>
    </tr>
    <tr>
      <th>MTR</th>
      <td>1509</td>
    </tr>
    <tr>
      <th>EJA</th>
      <td>1478</td>
    </tr>
    <tr>
      <th>SMR</th>
      <td>1193</td>
    </tr>
    <tr>
      <th>PCR</th>
      <td>1185</td>
    </tr>
    <tr>
      <th>IBE</th>
      <td>1151</td>
    </tr>
    <tr>
      <th>VUP</th>
      <td>1110</td>
    </tr>
    <tr>
      <th>PUU</th>
      <td>1075</td>
    </tr>
    <tr>
      <th>FLA</th>
      <td>1063</td>
    </tr>
    <tr>
      <th>I</th>
      <th>BOG</th>
      <td>1061</td>
    </tr>
    <tr>
      <th rowspan="38" valign="top">N</th>
      <th>PSO</th>
      <td>957</td>
    </tr>
    <tr>
      <th>VGP</th>
      <td>859</td>
    </tr>
    <tr>
      <th>EOH</th>
      <td>791</td>
    </tr>
    <tr>
      <th>PPN</th>
      <td>770</td>
    </tr>
    <tr>
      <th>SVI</th>
      <td>750</td>
    </tr>
    <tr>
      <th>TCO</th>
      <td>741</td>
    </tr>
    <tr>
      <th>CZU</th>
      <td>671</td>
    </tr>
    <tr>
      <th>NQU</th>
      <td>660</td>
    </tr>
    <tr>
      <th>TME</th>
      <td>616</td>
    </tr>
    <tr>
      <th>GPI</th>
      <td>597</td>
    </tr>
    <tr>
      <th>RCH</th>
      <td>595</td>
    </tr>
    <tr>
      <th>BUN</th>
      <td>586</td>
    </tr>
    <tr>
      <th>BMG</th>
      <td>548</td>
    </tr>
    <tr>
      <th>RVE</th>
      <td>528</td>
    </tr>
    <tr>
      <th>MDE</th>
      <td>436</td>
    </tr>
    <tr>
      <th>RAV</th>
      <td>416</td>
    </tr>
    <tr>
      <th>9CU</th>
      <td>416</td>
    </tr>
    <tr>
      <th>BBA</th>
      <td>397</td>
    </tr>
    <tr>
      <th>PZA</th>
      <td>393</td>
    </tr>
    <tr>
      <th>9AZ</th>
      <td>386</td>
    </tr>
    <tr>
      <th>9AI</th>
      <td>381</td>
    </tr>
    <tr>
      <th>9AS</th>
      <td>380</td>
    </tr>
    <tr>
      <th>BGA</th>
      <td>371</td>
    </tr>
    <tr>
      <th>PTL</th>
      <td>340</td>
    </tr>
    <tr>
      <th>MQU</th>
      <td>303</td>
    </tr>
    <tr>
      <th>7NT</th>
      <td>299</td>
    </tr>
    <tr>
      <th>APO</th>
      <td>295</td>
    </tr>
    <tr>
      <th>MMP</th>
      <td>282</td>
    </tr>
    <tr>
      <th>CAQ</th>
      <td>265</td>
    </tr>
    <tr>
      <th>7NS</th>
      <td>263</td>
    </tr>
    <tr>
      <th>PVA</th>
      <td>222</td>
    </tr>
    <tr>
      <th>SJE</th>
      <td>219</td>
    </tr>
    <tr>
      <th>COG</th>
      <td>215</td>
    </tr>
    <tr>
      <th>ACR</th>
      <td>210</td>
    </tr>
    <tr>
      <th>OCV</th>
      <td>210</td>
    </tr>
    <tr>
      <th>LMC</th>
      <td>206</td>
    </tr>
    <tr>
      <th>CPL</th>
      <td>203</td>
    </tr>
    <tr>
      <th>IPI</th>
      <td>198</td>
    </tr>
  </tbody>
</table>
</div>



### Número de destino y distribución


```python
print('Total de destino unicos', len(dfvuelos.destino.unique()))
pd.DataFrame(dfvuelos['destino'].value_counts()).join(dfvuelos['destino'].value_counts(normalize=True), lsuffix='_')
```

    Total de destino unicos 481






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>destino_</th>
      <th>destino</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>BOG</th>
      <td>21909</td>
      <td>0.227404</td>
    </tr>
    <tr>
      <th>VVC</th>
      <td>7130</td>
      <td>0.074006</td>
    </tr>
    <tr>
      <th>EYP</th>
      <td>5200</td>
      <td>0.053973</td>
    </tr>
    <tr>
      <th>CLO</th>
      <td>5017</td>
      <td>0.052074</td>
    </tr>
    <tr>
      <th>BAQ</th>
      <td>3857</td>
      <td>0.040034</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>FRO</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
    <tr>
      <th>PTP</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
    <tr>
      <th>MRF</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
    <tr>
      <th>HAC</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
    <tr>
      <th>7IJ</th>
      <td>1</td>
      <td>0.000010</td>
    </tr>
  </tbody>
</table>
<p>481 rows × 2 columns</p>
</div>



### Numero destino segmentado por su tipo de tráfico


```python
pd.DataFrame(dfvuelos[['tipoTrafico','destino']].value_counts())[0:60]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th></th>
      <th>0</th>
    </tr>
    <tr>
      <th>tipoTrafico</th>
      <th>destino</th>
      <th></th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="21" valign="top">N</th>
      <th>BOG</th>
      <td>20870</td>
    </tr>
    <tr>
      <th>VVC</th>
      <td>7126</td>
    </tr>
    <tr>
      <th>EYP</th>
      <td>5200</td>
    </tr>
    <tr>
      <th>CLO</th>
      <td>4916</td>
    </tr>
    <tr>
      <th>BAQ</th>
      <td>3808</td>
    </tr>
    <tr>
      <th>CTG</th>
      <td>2783</td>
    </tr>
    <tr>
      <th>NVA</th>
      <td>2593</td>
    </tr>
    <tr>
      <th>MVP</th>
      <td>2147</td>
    </tr>
    <tr>
      <th>UIB</th>
      <td>2103</td>
    </tr>
    <tr>
      <th>AUC</th>
      <td>2047</td>
    </tr>
    <tr>
      <th>CUC</th>
      <td>1785</td>
    </tr>
    <tr>
      <th>ADZ</th>
      <td>1763</td>
    </tr>
    <tr>
      <th>GYM</th>
      <td>1697</td>
    </tr>
    <tr>
      <th>MTR</th>
      <td>1511</td>
    </tr>
    <tr>
      <th>EJA</th>
      <td>1434</td>
    </tr>
    <tr>
      <th>SMR</th>
      <td>1169</td>
    </tr>
    <tr>
      <th>PCR</th>
      <td>1128</td>
    </tr>
    <tr>
      <th>IBE</th>
      <td>1127</td>
    </tr>
    <tr>
      <th>VUP</th>
      <td>1113</td>
    </tr>
    <tr>
      <th>FLA</th>
      <td>1106</td>
    </tr>
    <tr>
      <th>PUU</th>
      <td>1068</td>
    </tr>
    <tr>
      <th>I</th>
      <th>BOG</th>
      <td>1039</td>
    </tr>
    <tr>
      <th rowspan="31" valign="top">N</th>
      <th>PSO</th>
      <td>977</td>
    </tr>
    <tr>
      <th>VGP</th>
      <td>847</td>
    </tr>
    <tr>
      <th>PPN</th>
      <td>792</td>
    </tr>
    <tr>
      <th>EOH</th>
      <td>773</td>
    </tr>
    <tr>
      <th>SVI</th>
      <td>756</td>
    </tr>
    <tr>
      <th>TCO</th>
      <td>755</td>
    </tr>
    <tr>
      <th>CZU</th>
      <td>713</td>
    </tr>
    <tr>
      <th>NQU</th>
      <td>652</td>
    </tr>
    <tr>
      <th>TME</th>
      <td>636</td>
    </tr>
    <tr>
      <th>BMG</th>
      <td>614</td>
    </tr>
    <tr>
      <th>RCH</th>
      <td>608</td>
    </tr>
    <tr>
      <th>BUN</th>
      <td>592</td>
    </tr>
    <tr>
      <th>GPI</th>
      <td>562</td>
    </tr>
    <tr>
      <th>RVE</th>
      <td>501</td>
    </tr>
    <tr>
      <th>RAV</th>
      <td>444</td>
    </tr>
    <tr>
      <th>MDE</th>
      <td>444</td>
    </tr>
    <tr>
      <th>9CU</th>
      <td>431</td>
    </tr>
    <tr>
      <th>9AZ</th>
      <td>430</td>
    </tr>
    <tr>
      <th>PZA</th>
      <td>409</td>
    </tr>
    <tr>
      <th>BGA</th>
      <td>404</td>
    </tr>
    <tr>
      <th>9AI</th>
      <td>394</td>
    </tr>
    <tr>
      <th>9AS</th>
      <td>378</td>
    </tr>
    <tr>
      <th>BBA</th>
      <td>375</td>
    </tr>
    <tr>
      <th>PTL</th>
      <td>355</td>
    </tr>
    <tr>
      <th>MQU</th>
      <td>321</td>
    </tr>
    <tr>
      <th>APO</th>
      <td>314</td>
    </tr>
    <tr>
      <th>7NT</th>
      <td>310</td>
    </tr>
    <tr>
      <th>CAQ</th>
      <td>283</td>
    </tr>
    <tr>
      <th>MMP</th>
      <td>266</td>
    </tr>
    <tr>
      <th>SJE</th>
      <td>259</td>
    </tr>
    <tr>
      <th>7NS</th>
      <td>248</td>
    </tr>
    <tr>
      <th rowspan="2" valign="top">I</th>
      <th>MDE</th>
      <td>245</td>
    </tr>
    <tr>
      <th>MIA</th>
      <td>244</td>
    </tr>
    <tr>
      <th rowspan="5" valign="top">N</th>
      <th>OCV</th>
      <td>237</td>
    </tr>
    <tr>
      <th>ACR</th>
      <td>234</td>
    </tr>
    <tr>
      <th>PVA</th>
      <td>229</td>
    </tr>
    <tr>
      <th>IPI</th>
      <td>206</td>
    </tr>
    <tr>
      <th>COG</th>
      <td>206</td>
    </tr>
  </tbody>
</table>
</div>




## Proceso ETL
### Creación tabla registro Aeropuertos


```python
### Cambio de pandas a pyspark
aeropuertos = spark.createDataFrame(dfaeropuertos)
```

### Cambio de tipos de variables


```python
aeropuertos.printSchema()
```

    root
     |-- sigla: string (nullable = true)
     |-- idFechaConstruccion: string (nullable = true)
     |-- nombreAeropuerto: string (nullable = true)
     |-- categoria: string (nullable = true)
     |-- tipo: string (nullable = true)
     |-- departamento: string (nullable = true)
     |-- municipio: string (nullable = true)
     |-- latitud: double (nullable = true)
     |-- longitud: double (nullable = true)
     |-- propietario: string (nullable = true)
     |-- longitudPista: double (nullable = true)
     |-- anchoPista: double (nullable = true)
     |-- pbmo: double (nullable = true)
     |-- elevacion: double (nullable = true)
     |-- ano_flag: long (nullable = true)
    



```python
aeropuertos = aeropuertos.withColumn("idFechaConstruccion",aeropuertos.idFechaConstruccion.cast(DateType()))
aeropuertos = aeropuertos.withColumn("nombreAeropuerto",aeropuertos.nombreAeropuerto.cast(StringType()))
aeropuertos = aeropuertos.withColumn("categoria",aeropuertos.categoria.cast(StringType()))
aeropuertos = aeropuertos.withColumn("tipo",aeropuertos.tipo.cast(StringType()))
aeropuertos = aeropuertos.withColumn("departamento",aeropuertos.departamento.cast(StringType()))
aeropuertos = aeropuertos.withColumn("municipio",aeropuertos.municipio.cast(StringType()))
aeropuertos = aeropuertos.withColumn("latitud",aeropuertos.latitud.cast(FloatType()))
aeropuertos = aeropuertos.withColumn("longitud",aeropuertos.longitud.cast(FloatType()))
aeropuertos = aeropuertos.withColumn("propietario",aeropuertos.propietario.cast(StringType()))
aeropuertos = aeropuertos.withColumn("longitudPista",aeropuertos.longitudPista.cast(IntegerType()))
aeropuertos = aeropuertos.withColumn("anchoPista",aeropuertos.anchoPista.cast(IntegerType()))
aeropuertos = aeropuertos.withColumn("pbmo",aeropuertos.pbmo.cast(IntegerType()))
aeropuertos = aeropuertos.withColumn("elevacion",aeropuertos.elevacion.cast(IntegerType()))
```


```python
aeropuertos = aeropuertos.select(year('idFechaConstruccion').alias('ano'),
                           month('idFechaConstruccion').alias('mes'),'sigla','nombreAeropuerto','categoria','tipo','departamento','municipio','latitud','longitud',
 'propietario','longitudPista','anchoPista','pbmo','elevacion','ano_flag')

aeropuertos = aeropuertos.withColumn("ano",aeropuertos.ano.cast(IntegerType()))
aeropuertos = aeropuertos.withColumn("mes",aeropuertos.mes.cast(IntegerType()))
aeropuertos = aeropuertos.fillna({"ano": 2017, "mes": 7})   
```


```python
aeropuertos.toPandas()
```

    





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>ano</th>
      <th>mes</th>
      <th>sigla</th>
      <th>nombreAeropuerto</th>
      <th>categoria</th>
      <th>tipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>latitud</th>
      <th>longitud</th>
      <th>propietario</th>
      <th>longitudPista</th>
      <th>anchoPista</th>
      <th>pbmo</th>
      <th>elevacion</th>
      <th>ano_flag</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2015</td>
      <td>6</td>
      <td>7FO</td>
      <td>LA ISLA</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.4211</td>
      <td>-71.627098</td>
      <td>LA ISLA Y EL ROSARIO S.A.</td>
      <td>1079</td>
      <td>19</td>
      <td>3000</td>
      <td>538</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2015</td>
      <td>6</td>
      <td>7FO</td>
      <td>LA ISLA</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.4211</td>
      <td>-71.627098</td>
      <td>LA ISLA Y EL ROSARIO S.A.</td>
      <td>1321</td>
      <td>38</td>
      <td>3000</td>
      <td>538</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2013</td>
      <td>4</td>
      <td>7FU</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.193497</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>2141</td>
      <td>17</td>
      <td>5000</td>
      <td>564</td>
      <td>2014</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2013</td>
      <td>4</td>
      <td>7FU</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.193497</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>3853</td>
      <td>5</td>
      <td>5000</td>
      <td>564</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2013</td>
      <td>4</td>
      <td>7FU</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Público</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.193497</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>6667</td>
      <td>5</td>
      <td>5000</td>
      <td>564</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>1456</th>
      <td>2014</td>
      <td>1</td>
      <td>EET</td>
      <td>EL ESCOBAL</td>
      <td>Aeródromo</td>
      <td>Privado</td>
      <td>Tolima</td>
      <td>Ibagué</td>
      <td>4.3956</td>
      <td>-75.070801</td>
      <td>INVERSIONES AGROPECUARIAS DOIMA</td>
      <td>215</td>
      <td>10</td>
      <td>2000</td>
      <td>2450</td>
      <td>2018</td>
    </tr>
    <tr>
      <th>1457</th>
      <td>2014</td>
      <td>10</td>
      <td>LJB</td>
      <td>EL BORREGO</td>
      <td>Aeródromo</td>
      <td>Privado</td>
      <td>Cesar</td>
      <td>La Jagua de Ibirico</td>
      <td>9.5851</td>
      <td>-73.451897</td>
      <td>DRUMMOND LTD.</td>
      <td>1217</td>
      <td>56</td>
      <td>2000</td>
      <td>253</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1458</th>
      <td>2014</td>
      <td>10</td>
      <td>LJB</td>
      <td>EL BORREGO</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Cesar</td>
      <td>La Jagua de Ibirico</td>
      <td>9.5851</td>
      <td>-73.451897</td>
      <td>DRUMMOND LTD.</td>
      <td>957</td>
      <td>108</td>
      <td>2000</td>
      <td>253</td>
      <td>2018</td>
    </tr>
    <tr>
      <th>1459</th>
      <td>2014</td>
      <td>8</td>
      <td>YPL</td>
      <td>CIENAGA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Casanare</td>
      <td>Yopal</td>
      <td>5.2481</td>
      <td>-72.868599</td>
      <td>ALVARO MALAVER</td>
      <td>608</td>
      <td>10</td>
      <td>2000</td>
      <td>609</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1460</th>
      <td>2014</td>
      <td>8</td>
      <td>YPL</td>
      <td>CIENAGA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Casanare</td>
      <td>Yopal</td>
      <td>5.2481</td>
      <td>-72.868599</td>
      <td>ALVARO MALAVER</td>
      <td>84</td>
      <td>19</td>
      <td>2000</td>
      <td>609</td>
      <td>2018</td>
    </tr>
  </tbody>
</table>
<p>1461 rows × 16 columns</p>
</div>



### Concatenación entre el año y mes para formar llave idFecha


```python
aeropuertos = aeropuertos.select(concat_ws('-', aeropuertos.ano, aeropuertos.mes)
                                         .alias("idFechaConstruccion"),'sigla','nombreAeropuerto','categoria','tipo','departamento','municipio','latitud','longitud',
 'propietario','longitudPista','anchoPista','pbmo','elevacion','ano_flag')
```


```python
dfaeropuertos = aeropuertos.toPandas()
dfaeropuertos['idAeropuerto'] = dfaeropuertos.index
dfaeropuertos = dfaeropuertos[['idAeropuerto','idFechaConstruccion', 'sigla', 'nombreAeropuerto', 'categoria', 'tipo',
       'departamento', 'municipio', 'latitud', 'longitud', 'propietario',
       'longitudPista', 'anchoPista', 'pbmo', 'elevacion', 'ano_flag']]
dfaeropuertos
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idAeropuerto</th>
      <th>idFechaConstruccion</th>
      <th>sigla</th>
      <th>nombreAeropuerto</th>
      <th>categoria</th>
      <th>tipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>latitud</th>
      <th>longitud</th>
      <th>propietario</th>
      <th>longitudPista</th>
      <th>anchoPista</th>
      <th>pbmo</th>
      <th>elevacion</th>
      <th>ano_flag</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>2015-6</td>
      <td>7FO</td>
      <td>LA ISLA</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.4211</td>
      <td>-71.627098</td>
      <td>LA ISLA Y EL ROSARIO S.A.</td>
      <td>1079</td>
      <td>19</td>
      <td>3000</td>
      <td>538</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>2015-6</td>
      <td>7FO</td>
      <td>LA ISLA</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.4211</td>
      <td>-71.627098</td>
      <td>LA ISLA Y EL ROSARIO S.A.</td>
      <td>1321</td>
      <td>38</td>
      <td>3000</td>
      <td>538</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2</td>
      <td>2013-4</td>
      <td>7FU</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.193497</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>2141</td>
      <td>17</td>
      <td>5000</td>
      <td>564</td>
      <td>2014</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3</td>
      <td>2013-4</td>
      <td>7FU</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.193497</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>3853</td>
      <td>5</td>
      <td>5000</td>
      <td>564</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>4</th>
      <td>4</td>
      <td>2013-4</td>
      <td>7FU</td>
      <td>LA ESCONDIDA</td>
      <td>Aeródromo</td>
      <td>Público</td>
      <td>Meta</td>
      <td>Puerto Gaitán</td>
      <td>4.6108</td>
      <td>-71.193497</td>
      <td>PALMAS SICARARE S.A.S.</td>
      <td>6667</td>
      <td>5</td>
      <td>5000</td>
      <td>564</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>1456</th>
      <td>1456</td>
      <td>2014-1</td>
      <td>EET</td>
      <td>EL ESCOBAL</td>
      <td>Aeródromo</td>
      <td>Privado</td>
      <td>Tolima</td>
      <td>Ibagué</td>
      <td>4.3956</td>
      <td>-75.070801</td>
      <td>INVERSIONES AGROPECUARIAS DOIMA</td>
      <td>215</td>
      <td>10</td>
      <td>2000</td>
      <td>2450</td>
      <td>2018</td>
    </tr>
    <tr>
      <th>1457</th>
      <td>1457</td>
      <td>2014-10</td>
      <td>LJB</td>
      <td>EL BORREGO</td>
      <td>Aeródromo</td>
      <td>Privado</td>
      <td>Cesar</td>
      <td>La Jagua de Ibirico</td>
      <td>9.5851</td>
      <td>-73.451897</td>
      <td>DRUMMOND LTD.</td>
      <td>1217</td>
      <td>56</td>
      <td>2000</td>
      <td>253</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1458</th>
      <td>1458</td>
      <td>2014-10</td>
      <td>LJB</td>
      <td>EL BORREGO</td>
      <td>Aeródromo</td>
      <td>Fumigación</td>
      <td>Cesar</td>
      <td>La Jagua de Ibirico</td>
      <td>9.5851</td>
      <td>-73.451897</td>
      <td>DRUMMOND LTD.</td>
      <td>957</td>
      <td>108</td>
      <td>2000</td>
      <td>253</td>
      <td>2018</td>
    </tr>
    <tr>
      <th>1459</th>
      <td>1459</td>
      <td>2014-8</td>
      <td>YPL</td>
      <td>CIENAGA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Casanare</td>
      <td>Yopal</td>
      <td>5.2481</td>
      <td>-72.868599</td>
      <td>ALVARO MALAVER</td>
      <td>608</td>
      <td>10</td>
      <td>2000</td>
      <td>609</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1460</th>
      <td>1460</td>
      <td>2014-8</td>
      <td>YPL</td>
      <td>CIENAGA</td>
      <td>Aeródromo</td>
      <td>Aerocivil</td>
      <td>Casanare</td>
      <td>Yopal</td>
      <td>5.2481</td>
      <td>-72.868599</td>
      <td>ALVARO MALAVER</td>
      <td>84</td>
      <td>19</td>
      <td>2000</td>
      <td>609</td>
      <td>2018</td>
    </tr>
  </tbody>
</table>
<p>1461 rows × 16 columns</p>
</div>



### Observaciones

En un análisis continuo que se realizó a cada sigla de la tabla registro aeropuertos, se encontró que en la sigla CUC correspondiente al aeropuerto de CÚCUTA había registros de dos diferentes pistas o tipo de aeropuertos con características diferentes pero correspondientes a la misma sigla. Teniendo en cuenta que para su relación y saber que tipo de vuelo aterrizó en esas diferentes pistas, se debería tener una relación directa entre la tabla de hechos vuelo y la dimensión aeropuerto, pero no se encontró esta específica relación ya que el tipo de la dimensión aeropuerto es diferente al tipo_vuelo relacionado en la tabla de hechos. Para este análisis y comparación se necesitaría más conocimientos en esta área o a hablar con algún experto.

Es por esto que los registros relacionados al aeropuerto **CAMILO DAZA No.2** fueron eliminados del dataset.

### Revisión de nombre aeropuertos duplicados que tengan la misma sigla


```python
siglasrepetidas =[]
for i , r in dfaeropuertos.iterrows():
    sigla = r['sigla']
    filtro = dfaeropuertos[dfaeropuertos['sigla']== sigla]
    valor = len(filtro['nombreAeropuerto'].unique())
    if  valor > 1:
        siglasrepetidas.append(sigla)
```

### Eliminación registros


```python
drop_regisro = dfaeropuertos[dfaeropuertos['nombreAeropuerto']=='CAMILO DAZA No.2'].index
dfaeropuertos = dfaeropuertos.drop(drop_regisro)
dfaeropuertos[dfaeropuertos['sigla']== 'CUC']
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idAeropuerto</th>
      <th>idFechaConstruccion</th>
      <th>sigla</th>
      <th>nombreAeropuerto</th>
      <th>categoria</th>
      <th>tipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>latitud</th>
      <th>longitud</th>
      <th>propietario</th>
      <th>longitudPista</th>
      <th>anchoPista</th>
      <th>pbmo</th>
      <th>elevacion</th>
      <th>ano_flag</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>683</th>
      <td>683</td>
      <td>1987-2</td>
      <td>CUC</td>
      <td>CAMILO DAZA</td>
      <td>Internacional</td>
      <td>Aerocivil</td>
      <td>Norte de Santander</td>
      <td>San José de Cúcuta</td>
      <td>7.9274</td>
      <td>-72.511597</td>
      <td>AEROCIVIL</td>
      <td>2782</td>
      <td>60</td>
      <td>2000</td>
      <td>1027</td>
      <td>2014</td>
    </tr>
    <tr>
      <th>684</th>
      <td>684</td>
      <td>1987-2</td>
      <td>CUC</td>
      <td>CAMILO DAZA</td>
      <td>Internacional</td>
      <td>Público</td>
      <td>Norte de Santander</td>
      <td>San José de Cúcuta</td>
      <td>7.9274</td>
      <td>-72.511597</td>
      <td>AEROCIVIL</td>
      <td>3484</td>
      <td>120</td>
      <td>2000</td>
      <td>1027</td>
      <td>2015</td>
    </tr>
    <tr>
      <th>685</th>
      <td>685</td>
      <td>1987-2</td>
      <td>CUC</td>
      <td>CAMILO DAZA</td>
      <td>Internacional</td>
      <td>Público</td>
      <td>Norte de Santander</td>
      <td>San José de Cúcuta</td>
      <td>7.9274</td>
      <td>-72.511597</td>
      <td>AEROCIVIL</td>
      <td>5359</td>
      <td>159</td>
      <td>2000</td>
      <td>1027</td>
      <td>2016</td>
    </tr>
    <tr>
      <th>1175</th>
      <td>1175</td>
      <td>1987-2</td>
      <td>CUC</td>
      <td>CAMILO DAZA</td>
      <td>Internacional</td>
      <td>Fumigación</td>
      <td>Norte de Santander</td>
      <td>San José de Cúcuta</td>
      <td>7.9274</td>
      <td>-72.511597</td>
      <td>AEROCIVIL</td>
      <td>3718</td>
      <td>30</td>
      <td>2000</td>
      <td>1027</td>
      <td>2017</td>
    </tr>
    <tr>
      <th>1176</th>
      <td>1176</td>
      <td>1987-2</td>
      <td>CUC</td>
      <td>CAMILO DAZA</td>
      <td>Internacional</td>
      <td>Fumigación</td>
      <td>Norte de Santander</td>
      <td>San José de Cúcuta</td>
      <td>7.9274</td>
      <td>-72.511597</td>
      <td>AEROCIVIL</td>
      <td>4768</td>
      <td>30</td>
      <td>2000</td>
      <td>1027</td>
      <td>2018</td>
    </tr>
  </tbody>
</table>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
dfaeropuertos.to_csv('RegistroAeropuertos.csv', sep=',', index=False)
```

### Creación Tabla Registro Vuelos


```python
### Cambio de pandas a pyspark
vuelos = spark.createDataFrame(dfvuelos)
```

### Cambio de tipos de variables


```python
vuelos.printSchema()
```

    root
     |-- ano: long (nullable = true)
     |-- mes: long (nullable = true)
     |-- origen: string (nullable = true)
     |-- destino: string (nullable = true)
     |-- tipoEquipo: string (nullable = true)
     |-- tipoVuelo: string (nullable = true)
     |-- tipoTrafico: string (nullable = true)
     |-- empresa: string (nullable = true)
     |-- numeroVuelos: long (nullable = true)
     |-- numeroSillas: long (nullable = true)
     |-- cargaOfrecida: long (nullable = true)
     |-- numeroPasajeros: long (nullable = true)
     |-- cargaAbordo: long (nullable = true)
    



```python
vuelos = vuelos.withColumn("numeroVuelos",vuelos["numeroVuelos"].cast(IntegerType()))
vuelos = vuelos.withColumn("numeroSillas",vuelos["numeroSillas"].cast(IntegerType()))
vuelos = vuelos.withColumn("numeroPasajeros",vuelos["numeroPasajeros"].cast(IntegerType()))
vuelos = vuelos.withColumn("cargaOfrecida",vuelos["cargaOfrecida"].cast(IntegerType()))
vuelos = vuelos.withColumn("cargaAbordo",vuelos["cargaAbordo"].cast(IntegerType()))
vuelos = vuelos.withColumn("tipoTrafico",vuelos["tipoTrafico"].cast(StringType()))
```


```python
registrovuelos = vuelos[['ano', 'mes', 'origen', 'destino',"tipoEquipo","tipoVuelo","tipoTrafico","empresa" ,'numeroVuelos', 'numeroPasajeros', 'numeroSillas', 'cargaOfrecida', 'cargaAbordo',]]
registrovuelos = registrovuelos.select(concat_ws('-', registrovuelos.ano,registrovuelos.mes)
                                         .alias("idFecha"),'ano','origen', 'destino', "tipoEquipo","tipoVuelo","tipoTrafico","empresa",'numeroVuelos', 
                                         'numeroPasajeros', 'numeroSillas', 'cargaOfrecida', 'cargaAbordo')
registrovuelos.toPandas()
```

    





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>ano</th>
      <th>origen</th>
      <th>destino</th>
      <th>tipoEquipo</th>
      <th>tipoVuelo</th>
      <th>tipoTrafico</th>
      <th>empresa</th>
      <th>numeroVuelos</th>
      <th>numeroPasajeros</th>
      <th>numeroSillas</th>
      <th>cargaOfrecida</th>
      <th>cargaAbordo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2016-4</td>
      <td>2016</td>
      <td>IBE</td>
      <td>EOH</td>
      <td>C303</td>
      <td>T</td>
      <td>N</td>
      <td>AEROCHARTER ANDINA S.A.S.</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2010-4</td>
      <td>2010</td>
      <td>MVP</td>
      <td>MIS</td>
      <td>C172</td>
      <td>T</td>
      <td>N</td>
      <td>AEROLINEAS LLANERAS ARALL LTDA.</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>35</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2014-2</td>
      <td>2014</td>
      <td>EOH</td>
      <td>APO</td>
      <td>PA34</td>
      <td>T</td>
      <td>N</td>
      <td>PACIFICA DE AVIACION S.A.S</td>
      <td>10</td>
      <td>20</td>
      <td>0</td>
      <td>0</td>
      <td>1000</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2010-5</td>
      <td>2010</td>
      <td>BOG</td>
      <td>EYP</td>
      <td>JS41</td>
      <td>R</td>
      <td>N</td>
      <td>EASYFLY S.A</td>
      <td>149</td>
      <td>2391</td>
      <td>3407</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2012-10</td>
      <td>2012</td>
      <td>CLO</td>
      <td>MDE</td>
      <td>A320</td>
      <td>R</td>
      <td>N</td>
      <td>AVIANCA</td>
      <td>58</td>
      <td>5976</td>
      <td>8699</td>
      <td>486238</td>
      <td>1693</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>96339</th>
      <td>2016-2</td>
      <td>2016</td>
      <td>BAQ</td>
      <td>RCH</td>
      <td>PA31</td>
      <td>T</td>
      <td>N</td>
      <td>CHARTER DEL CARIBE S.A.</td>
      <td>1</td>
      <td>6</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96340</th>
      <td>2016-9</td>
      <td>2016</td>
      <td>BAQ</td>
      <td>APO</td>
      <td>PA31</td>
      <td>T</td>
      <td>N</td>
      <td>CHARTER DEL CARIBE S.A.</td>
      <td>1</td>
      <td>5</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96341</th>
      <td>2016-7</td>
      <td>2016</td>
      <td>UIB</td>
      <td>NQU</td>
      <td>PA34</td>
      <td>T</td>
      <td>N</td>
      <td>LOS HALCONES</td>
      <td>1</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96342</th>
      <td>2016-9</td>
      <td>2016</td>
      <td>MVP</td>
      <td>VVC</td>
      <td>DC3</td>
      <td>R</td>
      <td>N</td>
      <td>AIR COLOMBIA</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>3000</td>
      <td>2000</td>
    </tr>
    <tr>
      <th>96343</th>
      <td>2016-10</td>
      <td>2016</td>
      <td>VVC</td>
      <td>MVP</td>
      <td>DC3</td>
      <td>R</td>
      <td>N</td>
      <td>AIR COLOMBIA</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>6000</td>
      <td>3800</td>
    </tr>
  </tbody>
</table>
<p>96344 rows × 13 columns</p>
</div>



### Creación de dimensiones y llaves
A partir del dataframe de registros vuelos se derivó las dimensiones de tipo de equipo, tipo de vuelo, tipo de tráfico y empresa. con la finalidad de relacionar las características con las medidas de las tablas de hecho.


```python
dfvuelos = registrovuelos.toPandas()
```

    

### Tabla Empresa


```python
Empresa = dfvuelos[['empresa']]
lista = Empresa['empresa'].unique().tolist()
Empresa = pd.DataFrame(lista, columns=['tipoEmpresa'])
Empresa['idEmpresa'] = Empresa.index
Empresa.columns = ['empresa','idEmpresa']
Empresa = Empresa[['idEmpresa', 'empresa']]
Empresa
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idEmpresa</th>
      <th>empresa</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>AEROCHARTER ANDINA S.A.S.</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>AEROLINEAS LLANERAS ARALL LTDA.</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2</td>
      <td>PACIFICA DE AVIACION S.A.S</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3</td>
      <td>EASYFLY S.A</td>
    </tr>
    <tr>
      <th>4</th>
      <td>4</td>
      <td>AVIANCA</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>157</th>
      <td>157</td>
      <td>TRANSCARGA INTERNATIONAL AIRWAYS C.A.</td>
    </tr>
    <tr>
      <th>158</th>
      <td>158</td>
      <td>WESTERN GLOBAL</td>
    </tr>
    <tr>
      <th>159</th>
      <td>159</td>
      <td>KALITTA FLYING SERVICE, INC. (MORRISTOWN,TN)</td>
    </tr>
    <tr>
      <th>160</th>
      <td>160</td>
      <td>DELTA HELICOPTEROS S.A.S.</td>
    </tr>
    <tr>
      <th>161</th>
      <td>161</td>
      <td>FINNAIR</td>
    </tr>
  </tbody>
</table>
<p>162 rows × 2 columns</p>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
Empresa.to_csv('Empresa.csv', sep=',', index=False, encoding='utf-8')
```

### Tabla Equipo


```python
Equipo = dfvuelos[['tipoEquipo']]
lista = Equipo['tipoEquipo'].unique().tolist()
Equipo = pd.DataFrame(lista, columns=['tipoEquipo'])
Equipo['idEquipo'] = Equipo.index
Equipo.columns = ['tipoEquipo','idEquipo']
Equipo = Equipo[['idEquipo','tipoEquipo']]
Equipo 
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idEquipo</th>
      <th>tipoEquipo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>C303</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>C172</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2</td>
      <td>PA34</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3</td>
      <td>JS41</td>
    </tr>
    <tr>
      <th>4</th>
      <td>4</td>
      <td>A320</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>135</th>
      <td>135</td>
      <td>A306</td>
    </tr>
    <tr>
      <th>136</th>
      <td>136</td>
      <td>RJ85</td>
    </tr>
    <tr>
      <th>137</th>
      <td>137</td>
      <td>J41</td>
    </tr>
    <tr>
      <th>138</th>
      <td>138</td>
      <td>PA24</td>
    </tr>
    <tr>
      <th>139</th>
      <td>139</td>
      <td>B57</td>
    </tr>
  </tbody>
</table>
<p>140 rows × 2 columns</p>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
Equipo.to_csv('Equipo.csv', sep=',', index=False, encoding='utf-8')
```

### Tipo Vuelo


```python
tipoVuelo = dfvuelos[['tipoVuelo']]
lista = tipoVuelo['tipoVuelo'].unique().tolist()
tipoVuelo = pd.DataFrame(lista, columns=['tipoVuelo'])
tipoVuelo['idTipoVuelo'] = tipoVuelo.index
tipoVuelo.columns = ['tipoVuelo', 'idTipoVuelo']
tipoVuelo = tipoVuelo[['idTipoVuelo', 'tipoVuelo']]
tipoVuelo
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idTipoVuelo</th>
      <th>tipoVuelo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>T</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>R</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2</td>
      <td>A</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3</td>
      <td>C</td>
    </tr>
  </tbody>
</table>
</div>



### Exportación de datos .CSV para Cargarlos a SQL SERVER


```python
tipoVuelo.to_csv('TipoVuelo.csv', sep=',', index=False)
```

### Tabla Tráfico


```python
tipoTrafico = dfvuelos[['tipoTrafico']]
lista = tipoTrafico['tipoTrafico'].unique().tolist()
tipoTrafico = pd.DataFrame(lista, columns=['tipoTrafico'])
tipoTrafico['idTrafico'] = tipoTrafico.index
tipoTrafico.columns = ['tipoTrafico', 'idTrafico']
tipoTrafico = tipoTrafico[['idTrafico', 'tipoTrafico']]
tipoTrafico
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idTrafico</th>
      <th>tipoTrafico</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>N</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>I</td>
    </tr>
  </tbody>
</table>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
tipoTrafico.to_csv('TipoTrafico.csv', sep=',', index=False)
```

### Creación de relaciones de llaves foráneas para la Tabla de hechos registro de vuelos

**idEmpresa**


```python
dfvuelos['idEmpresa']=''
for i, r in dfvuelos.iterrows():
    empresa = r['empresa']
    for index, row in Empresa.iterrows():
        relacion = row['empresa']
        if  empresa == relacion:
            id = row['idEmpresa']
            dfvuelos['idEmpresa'][i] = id
```

**idTipoVuelo**


```python
dfvuelos['idTipoVuelo']=''
for i, r in dfvuelos.iterrows():
    equipo = r['tipoVuelo']
    for index, row in tipoVuelo.iterrows():
        relacion = row['tipoVuelo']
        if  equipo == relacion:
            id = row['idTipoVuelo']
            dfvuelos['idTipoVuelo'][i] = id
```

**idTrafico**


```python
dfvuelos['idTrafico']=''
for i, r in dfvuelos.iterrows():
    equipo = r['tipoTrafico']
    for index, row in tipoTrafico.iterrows():
        relacion = row['tipoTrafico']
        if equipo == relacion:
            id = row['idTrafico']
            dfvuelos['idTrafico'][i] = id

```

**idEquipos**


```python
dfvuelos['idEquipos']=''
for i, r in dfvuelos.iterrows():
    equipo = r['tipoEquipo']
    for index, row in Equipo.iterrows():
        relacion = row['tipoEquipo']
        if  equipo == relacion:
            id = row['idEquipo']
            dfvuelos['idEquipos'][i] = id
```

**idOrigen**


```python
dfvuelos['idOrigen']=''
for index, row in dfvuelos.iterrows():
    ano2 = row['ano']
    sigla2 = row['origen']
    for i, r in dfaeropuertos.iterrows():
        sigla = r['sigla']
        ano = r['ano_flag']
        if sigla == sigla2:
            if ano2 <= 2014:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla]) & dfaeropuertos['ano_flag'].isin([2014])]
                idfinal = filtro['idAeropuerto'].to_string(index=False)
                dfvuelos['idOrigen'][index] = idfinal
            if ano2 == 2015:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla]) & dfaeropuertos['ano_flag'].isin([2015])]
                idfinal = filtro['idAeropuerto'].to_string(index=False)
                dfvuelos['idOrigen'][index] = idfinal
            if ano2 == 2016:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla]) & dfaeropuertos['ano_flag'].isin([2016])]
                idfinal = filtro['idAeropuerto'].to_string(index=False)
                dfvuelos['idOrigen'][index] = idfinal
            if ano2 == 2017:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla]) & dfaeropuertos['ano_flag'].isin([2017])]
                idfinal = filtro['idAeropuerto'].to_string(index=False)
                dfvuelos['idOrigen'][index] = idfinal
            if ano2 >= 2018:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla])]
                idfinal2 = filtro['ano_flag'].idxmax()
                dfvuelos['idOrigen'][index] = idfinal2

```


```python
dfvuelos['idDestino']=''
for index, row in dfvuelos.iterrows():
    ano2 = row['ano']
    sigla2 = row['destino']
    for i, r in dfaeropuertos.iterrows():
        sigla = r['sigla']
        ano = r['ano_flag']
        if sigla == sigla2:
            if ano2 <= 2014:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla]) & dfaeropuertos['ano_flag'].isin([2014])]
                idfinal = filtro['idAeropuerto'].to_string(index=False)
                dfvuelos['idDestino'][index] = idfinal
            if ano2 == 2015:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla]) & dfaeropuertos['ano_flag'].isin([2015])]
                idfinal = filtro['idAeropuerto'].to_string(index=False)
                dfvuelos['idDestino'][index] = idfinal
            if ano2 == 2016:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla]) & dfaeropuertos['ano_flag'].isin([2016])]
                idfinal = filtro['idAeropuerto'].to_string(index=False)
                dfvuelos['idDestino'][index] = idfinal
            if ano2 == 2017:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla]) & dfaeropuertos['ano_flag'].isin([2017])]
                idfinal = filtro['idAeropuerto'].to_string(index=False)
                dfvuelos['idDestino'][index] = idfinal
            if ano2 >= 2018:
                filtro = dfaeropuertos[dfaeropuertos['sigla'].isin([sigla])]
                idfinal2 = filtro['ano_flag'].idxmax()
                dfvuelos['idDestino'][index] = idfinal2
```

### Observaciones
Se encontró una particularidad la cual fue que muchos de los vuelos ya sea de origen/destino los aeropuertos en donde se realizaba la operación no aparecen en la tabla o dimensión **REGISTROAEROPUERTO**. Para este caso se coloco una etiqueta  de **99999**, la cual hará referencia a los vuelos que no podemos relacionar con su aeropuerto.


```python
dfvuelos
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>idEmpresa</th>
      <th>idEquipos</th>
      <th>idTipoVuelo</th>
      <th>idTrafico</th>
      <th>idOrigen</th>
      <th>idDestino</th>
      <th>numeroVuelos</th>
      <th>numeroPasajeros</th>
      <th>numeroSillas</th>
      <th>cargaOfrecida</th>
      <th>cargaAbordo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2016-4</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>721</td>
      <td>99999</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2010-4</td>
      <td>1</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>749</td>
      <td>99999</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>35</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2014-2</td>
      <td>2</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>99999</td>
      <td>600</td>
      <td>10</td>
      <td>20</td>
      <td>0</td>
      <td>0</td>
      <td>1000</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2010-5</td>
      <td>3</td>
      <td>3</td>
      <td>1</td>
      <td>0</td>
      <td>656</td>
      <td>704</td>
      <td>149</td>
      <td>2391</td>
      <td>3407</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2012-10</td>
      <td>4</td>
      <td>4</td>
      <td>1</td>
      <td>0</td>
      <td>671</td>
      <td>99999</td>
      <td>58</td>
      <td>5976</td>
      <td>8699</td>
      <td>486238</td>
      <td>1693</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>96339</th>
      <td>2016-2</td>
      <td>50</td>
      <td>5</td>
      <td>0</td>
      <td>0</td>
      <td>628</td>
      <td>802</td>
      <td>1</td>
      <td>6</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96340</th>
      <td>2016-9</td>
      <td>50</td>
      <td>5</td>
      <td>0</td>
      <td>0</td>
      <td>628</td>
      <td>602</td>
      <td>1</td>
      <td>5</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96341</th>
      <td>2016-7</td>
      <td>12</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>832</td>
      <td>754</td>
      <td>1</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96342</th>
      <td>2016-9</td>
      <td>15</td>
      <td>15</td>
      <td>1</td>
      <td>0</td>
      <td>751</td>
      <td>844</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>3000</td>
      <td>2000</td>
    </tr>
    <tr>
      <th>96343</th>
      <td>2016-10</td>
      <td>15</td>
      <td>15</td>
      <td>1</td>
      <td>0</td>
      <td>844</td>
      <td>751</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>6000</td>
      <td>3800</td>
    </tr>
  </tbody>
</table>
<p>96344 rows × 12 columns</p>
</div>




```python
origen = dfvuelos[dfvuelos['idOrigen'].isnull()==True]
##print("Aeropuertos que hacen falta:",len(origen['origen'].unique()))

```

### Cantidad de registros sin relacionar


```python
dfvuelos.isnull().sum()
```




    idFecha               0
    ano                   0
    origen                0
    destino               0
    tipoEquipo            0
    tipoVuelo             0
    tipoTrafico           0
    empresa               0
    numeroVuelos          0
    numeroPasajeros       0
    numeroSillas          0
    cargaOfrecida         0
    cargaAbordo           0
    idDestino          7617
    idOrigen           7382
    idEmpresa             0
    idTipoVuelo           0
    idTrafico             0
    idEquipos             0
    dtype: int64



### Reemplazo de valores por etiqueta 99999


```python
dfvuelos = dfvuelos.fillna(99999)
dfvuelos.isnull().sum()
```




    idFecha            0
    ano                0
    origen             0
    destino            0
    tipoEquipo         0
    tipoVuelo          0
    tipoTrafico        0
    empresa            0
    numeroVuelos       0
    numeroPasajeros    0
    numeroSillas       0
    cargaOfrecida      0
    cargaAbordo        0
    idDestino          0
    idOrigen           0
    idEmpresa          0
    idTipoVuelo        0
    idTrafico          0
    idEquipos          0
    dtype: int64




```python
dfvuelos = dfvuelos[['idFecha', 'idEmpresa', 'idEquipos','idTipoVuelo', 'idTrafico', 'idOrigen','idDestino',
        'numeroVuelos', 'numeroPasajeros','numeroSillas', 'cargaOfrecida', 'cargaAbordo' ]]
dfvuelos
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>idEmpresa</th>
      <th>idEquipos</th>
      <th>idTipoVuelo</th>
      <th>idTrafico</th>
      <th>idOrigen</th>
      <th>idDestino</th>
      <th>numeroVuelos</th>
      <th>numeroPasajeros</th>
      <th>numeroSillas</th>
      <th>cargaOfrecida</th>
      <th>cargaAbordo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2016-4</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>721</td>
      <td>99999</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2010-4</td>
      <td>1</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>749</td>
      <td>99999</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>35</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2014-2</td>
      <td>2</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>99999</td>
      <td>600</td>
      <td>10</td>
      <td>20</td>
      <td>0</td>
      <td>0</td>
      <td>1000</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2010-5</td>
      <td>3</td>
      <td>3</td>
      <td>1</td>
      <td>0</td>
      <td>656</td>
      <td>704</td>
      <td>149</td>
      <td>2391</td>
      <td>3407</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2012-10</td>
      <td>4</td>
      <td>4</td>
      <td>1</td>
      <td>0</td>
      <td>671</td>
      <td>99999</td>
      <td>58</td>
      <td>5976</td>
      <td>8699</td>
      <td>486238</td>
      <td>1693</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>96339</th>
      <td>2016-2</td>
      <td>50</td>
      <td>5</td>
      <td>0</td>
      <td>0</td>
      <td>628</td>
      <td>802</td>
      <td>1</td>
      <td>6</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96340</th>
      <td>2016-9</td>
      <td>50</td>
      <td>5</td>
      <td>0</td>
      <td>0</td>
      <td>628</td>
      <td>602</td>
      <td>1</td>
      <td>5</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96341</th>
      <td>2016-7</td>
      <td>12</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>832</td>
      <td>754</td>
      <td>1</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
    </tr>
    <tr>
      <th>96342</th>
      <td>2016-9</td>
      <td>15</td>
      <td>15</td>
      <td>1</td>
      <td>0</td>
      <td>751</td>
      <td>844</td>
      <td>1</td>
      <td>0</td>
      <td>0</td>
      <td>3000</td>
      <td>2000</td>
    </tr>
    <tr>
      <th>96343</th>
      <td>2016-10</td>
      <td>15</td>
      <td>15</td>
      <td>1</td>
      <td>0</td>
      <td>844</td>
      <td>751</td>
      <td>2</td>
      <td>0</td>
      <td>0</td>
      <td>6000</td>
      <td>3800</td>
    </tr>
  </tbody>
</table>
<p>96344 rows × 12 columns</p>
</div>




```python
dfvuelos.to_csv('HechoRegistroVuelos.csv', sep=',', index=False)
```
-----------

## Integración de tabla Accidentes
```python
import warnings
warnings.filterwarnings('ignore')
warnings.simplefilter('ignore')
import pandas as pd

from pyspark.sql.functions import year, month, dayofmonth
from pyspark.sql import Window
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql import functions
from pyspark.sql.types import StructType
from pyspark import SparkContext, SparkConf, SQLContext
from pyspark.sql.types import FloatType, IntegerType, DateType, StringType, DoubleType,BinaryType
from pyspark.sql.functions import udf, isnan, when, count, col, coalesce, lit, avg, mean, concat, concat_ws
```


```python
spark_context = SparkContext()
sql_context = SQLContext(spark_context)
spark = sql_context.sparkSession
spark.sparkContext.setLogLevel("WARN")
```

    21/11/30 20:18:49 WARN Utils: Your hostname, Tefys-MacBook-Pro.local resolves to a loopback address: 127.0.0.1; using 192.168.1.11 instead (on interface en0)
    21/11/30 20:18:49 WARN Utils: Set SPARK_LOCAL_IP if you need to bind to another address
    WARNING: An illegal reflective access operation has occurred
    WARNING: Illegal reflective access by org.apache.spark.unsafe.Platform (file:/Users/tefy/opt/miniconda3/envs/modelos_esta/lib/python3.8/site-packages/pyspark/jars/spark-unsafe_2.12-3.2.0.jar) to constructor java.nio.DirectByteBuffer(long,int)
    WARNING: Please consider reporting this to the maintainers of org.apache.spark.unsafe.Platform
    WARNING: Use --illegal-access=warn to enable warnings of further illegal reflective access operations
    WARNING: All illegal access operations will be denied in a future release
    Using Spark's default log4j profile: org/apache/spark/log4j-defaults.properties
    Setting default log level to "WARN".
    To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
    21/11/30 20:18:52 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable


### Perfilamiento y transformación de los datos
### Accidentes
Realizaremos un análisis exploratorio del conjunto de datos del archivo accidentes y obtendremos algunas observaciones.


```python
accidentes = spark.read.load("Accidentes_Aereos.csv", format = "csv", sep = ";", inferSchema = "true", header = "true", encoding= 'UTF-8')
```

### Tipos de las variables del dataframe


```python
accidentes.printSchema()
```

    root
     |-- Ano: integer (nullable = true)
     |-- Fecha: string (nullable = true)
     |-- Matricula: string (nullable = true)
     |-- Designador: string (nullable = true)
     |-- Departamento: string (nullable = true)
     |-- Municipio: string (nullable = true)
     |-- Referencia: string (nullable = true)
     |-- InformeFinal: string (nullable = true)
     |-- Categoria: string (nullable = true)
    



```python
accidentes.toPandas()
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>Ano</th>
      <th>Fecha</th>
      <th>Matricula</th>
      <th>Designador</th>
      <th>Departamento</th>
      <th>Municipio</th>
      <th>Referencia</th>
      <th>InformeFinal</th>
      <th>Categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2010</td>
      <td>4-sept</td>
      <td>_HK1740</td>
      <td>C188</td>
      <td>Magdalena</td>
      <td>Cienaga</td>
      <td>Finca San Antonio</td>
      <td>HK 1740</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2010</td>
      <td>5-abr</td>
      <td>_HK4488</td>
      <td>_F100</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Ad. El Dorado</td>
      <td>HK 4488</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2010</td>
      <td>6-mar</td>
      <td>_HK4546</td>
      <td>_PA28</td>
      <td>_Norte De Santander</td>
      <td>Tibu</td>
      <td>Ad. Tibu</td>
      <td>HK 4546</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2010</td>
      <td>jul-26</td>
      <td>HK1911</td>
      <td>C185</td>
      <td>_Meta</td>
      <td>Vista Hermosa</td>
      <td>Ad. Vista Hermosa</td>
      <td>HK 1911</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2010</td>
      <td>dic-23</td>
      <td>_HK2626</td>
      <td>_PA28</td>
      <td>Caldas</td>
      <td>Manizales</td>
      <td>Ad. La Nubia</td>
      <td>HK 2626G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>196</th>
      <td>2016</td>
      <td>nov-29</td>
      <td>CP2933</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>None</td>
      <td>COL-16-37-GIA</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>197</th>
      <td>2016</td>
      <td>nov-29</td>
      <td>CP2933</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>None</td>
      <td>COL-16-37-GIA</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>198</th>
      <td>2016</td>
      <td>nov-29</td>
      <td>CP2933</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>None</td>
      <td>None</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>199</th>
      <td>2016</td>
      <td>nov-30</td>
      <td>HK4672</td>
      <td>PA34</td>
      <td>Meta</td>
      <td>Villavicencio</td>
      <td>None</td>
      <td>COL-16-39-GIA</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>200</th>
      <td>2016</td>
      <td>dic-20</td>
      <td>HK4544</td>
      <td>B722</td>
      <td>Vichada</td>
      <td>Puerto Carreño</td>
      <td>None</td>
      <td>COL-16-40-GIA</td>
      <td>Accidente</td>
    </tr>
  </tbody>
</table>
<p>201 rows × 9 columns</p>
</div>



### Selección y organización de datos

A partir de los objetivos del análisis y el modelo propuesto, se selecciona las variables o columnas a tener en cuenta.


```python
accidentes = accidentes.selectExpr('Ano as idFecha', 'Matricula as matricula', 'Designador as TipoEquipo', 'Departamento as departamento',
                                    'Municipio as municipio', 'Referencia as referencias', 'InformeFinal as informeFinal', 'Categoria as categoria')
```


```python
accidentes.toPandas()
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>referencias</th>
      <th>informeFinal</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2010</td>
      <td>_HK1740</td>
      <td>C188</td>
      <td>Magdalena</td>
      <td>Cienaga</td>
      <td>Finca San Antonio</td>
      <td>HK 1740</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2010</td>
      <td>_HK4488</td>
      <td>_F100</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Ad. El Dorado</td>
      <td>HK 4488</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2010</td>
      <td>_HK4546</td>
      <td>_PA28</td>
      <td>_Norte De Santander</td>
      <td>Tibu</td>
      <td>Ad. Tibu</td>
      <td>HK 4546</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2010</td>
      <td>HK1911</td>
      <td>C185</td>
      <td>_Meta</td>
      <td>Vista Hermosa</td>
      <td>Ad. Vista Hermosa</td>
      <td>HK 1911</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2010</td>
      <td>_HK2626</td>
      <td>_PA28</td>
      <td>Caldas</td>
      <td>Manizales</td>
      <td>Ad. La Nubia</td>
      <td>HK 2626G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>196</th>
      <td>2016</td>
      <td>CP2933</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>None</td>
      <td>COL-16-37-GIA</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>197</th>
      <td>2016</td>
      <td>CP2933</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>None</td>
      <td>COL-16-37-GIA</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>198</th>
      <td>2016</td>
      <td>CP2933</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>None</td>
      <td>None</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>199</th>
      <td>2016</td>
      <td>HK4672</td>
      <td>PA34</td>
      <td>Meta</td>
      <td>Villavicencio</td>
      <td>None</td>
      <td>COL-16-39-GIA</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>200</th>
      <td>2016</td>
      <td>HK4544</td>
      <td>B722</td>
      <td>Vichada</td>
      <td>Puerto Carreño</td>
      <td>None</td>
      <td>COL-16-40-GIA</td>
      <td>Accidente</td>
    </tr>
  </tbody>
</table>
<p>201 rows × 8 columns</p>
</div>



### Limpieza de datos



```python
dfaccidentes = accidentes.toPandas()
dfaccidentes['matricula'] =  dfaccidentes['matricula'].str.replace('_','')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('_','')
dfaccidentes['departamento'] =  dfaccidentes['departamento'].str.replace('_','')
dfaccidentes[0:50]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>referencias</th>
      <th>informeFinal</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2010</td>
      <td>HK1740</td>
      <td>C188</td>
      <td>Magdalena</td>
      <td>Cienaga</td>
      <td>Finca San Antonio</td>
      <td>HK 1740</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2010</td>
      <td>HK4488</td>
      <td>F100</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Ad. El Dorado</td>
      <td>HK 4488</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2010</td>
      <td>HK4546</td>
      <td>PA28</td>
      <td>Norte De Santander</td>
      <td>Tibu</td>
      <td>Ad. Tibu</td>
      <td>HK 4546</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2010</td>
      <td>HK1911</td>
      <td>C185</td>
      <td>Meta</td>
      <td>Vista Hermosa</td>
      <td>Ad. Vista Hermosa</td>
      <td>HK 1911</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2010</td>
      <td>HK2626</td>
      <td>PA28</td>
      <td>Caldas</td>
      <td>Manizales</td>
      <td>Ad. La Nubia</td>
      <td>HK 2626G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>5</th>
      <td>2011</td>
      <td>HK861G</td>
      <td>PA18</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Ad. Guaymaral</td>
      <td>HK 861G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>6</th>
      <td>2011</td>
      <td>HK2264</td>
      <td>C172</td>
      <td>Bolivar</td>
      <td>Mompox</td>
      <td>Caserio La Boquilla</td>
      <td>HK 2264</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>7</th>
      <td>2011</td>
      <td>HK4253</td>
      <td>B732</td>
      <td>Vaupes</td>
      <td>Mitu</td>
      <td>Ad.Fabio Leon Bentley</td>
      <td>HK 4253</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>8</th>
      <td>2011</td>
      <td>HK4108</td>
      <td>BE20</td>
      <td>Vichada</td>
      <td>Cumaribo</td>
      <td>Pista Cumaribo</td>
      <td>HK 4108</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>9</th>
      <td>2011</td>
      <td>HK1822</td>
      <td>C188</td>
      <td>Magdalena</td>
      <td>Santa Marta</td>
      <td>Sevilla</td>
      <td>HK 1822</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>10</th>
      <td>2011</td>
      <td>HK1438</td>
      <td>C182</td>
      <td>Vaupes</td>
      <td>San Jose De Cananari</td>
      <td>Pista Cananari</td>
      <td>HK 1438</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>11</th>
      <td>2011</td>
      <td>HK2251</td>
      <td>C188</td>
      <td>Meta</td>
      <td>Aeródromo El Convento Base Principal ARFA</td>
      <td>None</td>
      <td>HK 2251</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>12</th>
      <td>2011</td>
      <td>HK470G</td>
      <td>PA18</td>
      <td>Valle Del Cauca</td>
      <td>Buga</td>
      <td>Laguna De Sonso</td>
      <td>HK 470G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>13</th>
      <td>2011</td>
      <td>HK622</td>
      <td>PA25</td>
      <td>Tolima</td>
      <td>Espinal</td>
      <td>Ad. San Jeronimo</td>
      <td>HK 622</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>14</th>
      <td>2011</td>
      <td>HK4276</td>
      <td>B206</td>
      <td>Antioquia</td>
      <td>San Andres De Cuerguia</td>
      <td>None</td>
      <td>HK 4276</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>15</th>
      <td>2011</td>
      <td>N51RM</td>
      <td>PA31</td>
      <td>Bolivar</td>
      <td>Cartagena</td>
      <td>Ad. Rafael Nuñez</td>
      <td>N 51RM</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>16</th>
      <td>2011</td>
      <td>HK1328G</td>
      <td>PA28</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Ad. Guaymaral</td>
      <td>HK 1328G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>17</th>
      <td>2011</td>
      <td>N926AE</td>
      <td>JS41</td>
      <td>Afganistan</td>
      <td>Maymana</td>
      <td>None</td>
      <td>N 926AE</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>18</th>
      <td>2011</td>
      <td>HK4735</td>
      <td>AS35</td>
      <td>Meta</td>
      <td>Puerto Trujillo</td>
      <td>Volante</td>
      <td>HK 4735</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>19</th>
      <td>2011</td>
      <td>HK1685G</td>
      <td>PA28</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Ad. Guaymaral</td>
      <td>HK 1685G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>20</th>
      <td>2011</td>
      <td>HK585</td>
      <td>PA25</td>
      <td>Tolima</td>
      <td>Lerida</td>
      <td>Finca La Carolina</td>
      <td>HK 585</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>21</th>
      <td>2011</td>
      <td>HK3254</td>
      <td>C421</td>
      <td>Putumayo</td>
      <td>Puerto Leguizamo</td>
      <td>Pista Puerto Leguizamo</td>
      <td>HK 3254</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>22</th>
      <td>2011</td>
      <td>HK4570G</td>
      <td>PA34</td>
      <td>Meta</td>
      <td>Apiay</td>
      <td>Comando Aéreo No. 2</td>
      <td>HK 4570G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>23</th>
      <td>2011</td>
      <td>HK4686/FAC3113</td>
      <td>PA31/AT29</td>
      <td>Arauca</td>
      <td>Arauca</td>
      <td>Ad. Santiago Perez Quiroz</td>
      <td>HK 4686</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>24</th>
      <td>2011</td>
      <td>HK1422/HK4517</td>
      <td>C188/C303</td>
      <td>Cesar</td>
      <td>San Martín</td>
      <td>Ad. Las Palmas</td>
      <td>HK 4517 HK 1422</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>25</th>
      <td>2011</td>
      <td>HK4417</td>
      <td>C402</td>
      <td>Choco</td>
      <td>Quibdo</td>
      <td>Ad. El Caraño</td>
      <td>HK 4417</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>26</th>
      <td>2011</td>
      <td>HK1863G</td>
      <td>PA28</td>
      <td>Atlantico</td>
      <td>Puerto Colombia</td>
      <td>Puerto Velero</td>
      <td>HK 1863G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>27</th>
      <td>2012</td>
      <td>HK2432</td>
      <td>C172</td>
      <td>Meta</td>
      <td>Fuente De Oro</td>
      <td>Ad. Majagual</td>
      <td>HK 2432</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>28</th>
      <td>2012</td>
      <td>HK4222</td>
      <td>B212</td>
      <td>Arauca</td>
      <td>Arauca</td>
      <td>2 MN Ad. Arauca</td>
      <td>HK 4222</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>29</th>
      <td>2012</td>
      <td>HK4504</td>
      <td>B727</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Ad. El Dorado 13R</td>
      <td>HK 4504</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>30</th>
      <td>2012</td>
      <td>HK3289</td>
      <td>AT3P</td>
      <td>Antioquia</td>
      <td>Apartado</td>
      <td>Finca El Guaro</td>
      <td>HK 3289</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>31</th>
      <td>2012</td>
      <td>HK4465</td>
      <td>B727</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Ad. El Dorado 13R</td>
      <td>HK 4465</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>32</th>
      <td>2012</td>
      <td>N618MX</td>
      <td>A318</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>Ruta Bog - BAQ (En Vuelo)_</td>
      <td>N 618MX</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>33</th>
      <td>2012</td>
      <td>HK727</td>
      <td>B721</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Ad. El Dorado 13L</td>
      <td>HK 727</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>34</th>
      <td>2012</td>
      <td>HK4160</td>
      <td>MI17</td>
      <td>Putumayo</td>
      <td>Villa Garzon</td>
      <td>Ad. Cananguchal</td>
      <td>HK 4160</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>35</th>
      <td>2012</td>
      <td>HK365</td>
      <td>C180</td>
      <td>Meta</td>
      <td>Villavicencio</td>
      <td>Ad. Vanguardia</td>
      <td>HK 365</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>36</th>
      <td>2012</td>
      <td>HK1912</td>
      <td>C150</td>
      <td>Tolima</td>
      <td>Mariquita</td>
      <td>Ad. Jose Celestino Mutis</td>
      <td>HK 1912</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>37</th>
      <td>2012</td>
      <td>HK2090G</td>
      <td>C152</td>
      <td>Tolima</td>
      <td>Alvarado</td>
      <td>Pista Calicanto</td>
      <td>HK 2090G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>38</th>
      <td>2012</td>
      <td>HK3200G</td>
      <td>C208</td>
      <td>Caqueta</td>
      <td>Araracuara</td>
      <td>Ad. Araracuara</td>
      <td>HK 3200G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>39</th>
      <td>2012</td>
      <td>HK365</td>
      <td>C180</td>
      <td>Meta</td>
      <td>Villavicencio</td>
      <td>Pompeya</td>
      <td>HK 365</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>40</th>
      <td>2012</td>
      <td>N401AV/HK4775</td>
      <td>A320/JS41</td>
      <td>Cundinamarca</td>
      <td>Fix Vulam</td>
      <td>None</td>
      <td>HK 4775</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>41</th>
      <td>2012</td>
      <td>HK4817/N614NK</td>
      <td>A320/A320</td>
      <td>Antioquia</td>
      <td>Rionegro</td>
      <td>VOR RNG_</td>
      <td>HK 4871 N 614NK</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>42</th>
      <td>2012</td>
      <td>HK1519</td>
      <td>C182</td>
      <td>Meta</td>
      <td>Veracuz</td>
      <td>Pista La Esmeralda</td>
      <td>HK 1519</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>43</th>
      <td>2012</td>
      <td>HP1371</td>
      <td>B737</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Ad. El Dorado</td>
      <td>HP 1371</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>44</th>
      <td>2013</td>
      <td>HK2314</td>
      <td>C172</td>
      <td>Vaupes</td>
      <td>Campo Alegre</td>
      <td>Resguardo Berrocal</td>
      <td>HK 2314_</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>45</th>
      <td>2013</td>
      <td>HK4741</td>
      <td>C402</td>
      <td>Choco</td>
      <td>Quibdo</td>
      <td>Ad. El Caraño</td>
      <td>HK 4741_</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>46</th>
      <td>2013</td>
      <td>HK2248G</td>
      <td>C152</td>
      <td>Santander</td>
      <td>Barrancabermeja</td>
      <td>Finca Hebrón</td>
      <td>HK 2248</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>47</th>
      <td>2013</td>
      <td>NSE8663/EFY9066</td>
      <td>D328/JS41</td>
      <td>None</td>
      <td>Fix Peque</td>
      <td>_Aerovóa B689</td>
      <td>NS E8663 EF Y9066</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>48</th>
      <td>2013</td>
      <td>HK4353</td>
      <td>C402</td>
      <td>Choco</td>
      <td>Pizarro</td>
      <td>Ad. Pizarro</td>
      <td>HK 4353</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>49</th>
      <td>2013</td>
      <td>YV2357</td>
      <td>BE58</td>
      <td>Vichada</td>
      <td>Puerto Carreño</td>
      <td>Ad. German Olano</td>
      <td>YV 2357_</td>
      <td>Incidente Grave</td>
    </tr>
  </tbody>
</table>
</div>



### Se agrega columna de medida para la cantidad de accidentes


```python
dfaccidentes['numeroAccidentes'] = ''
dfaccidentes['numeroAccidentes'] = dfaccidentes['numeroAccidentes'].str.replace('', '1')
dfaccidentes['numeroAccidentes'] =dfaccidentes['numeroAccidentes'].astype(int)
dfaccidentes = dfaccidentes[['idFecha', 'TipoEquipo', 'departamento', 'municipio', 'categoria','numeroAccidentes']]
dfaccidentes
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>2010</td>
      <td>C188</td>
      <td>Magdalena</td>
      <td>Cienaga</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
    <tr>
      <th>1</th>
      <td>2010</td>
      <td>F100</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2010</td>
      <td>PA28</td>
      <td>Norte De Santander</td>
      <td>Tibu</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
    <tr>
      <th>3</th>
      <td>2010</td>
      <td>C185</td>
      <td>Meta</td>
      <td>Vista Hermosa</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
    <tr>
      <th>4</th>
      <td>2010</td>
      <td>PA28</td>
      <td>Caldas</td>
      <td>Manizales</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>196</th>
      <td>2016</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>Accidente</td>
      <td>1</td>
    </tr>
    <tr>
      <th>197</th>
      <td>2016</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>Accidente</td>
      <td>1</td>
    </tr>
    <tr>
      <th>198</th>
      <td>2016</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
      <td>Accidente</td>
      <td>1</td>
    </tr>
    <tr>
      <th>199</th>
      <td>2016</td>
      <td>PA34</td>
      <td>Meta</td>
      <td>Villavicencio</td>
      <td>Accidente</td>
      <td>1</td>
    </tr>
    <tr>
      <th>200</th>
      <td>2016</td>
      <td>B722</td>
      <td>Vichada</td>
      <td>Puerto Carreño</td>
      <td>Accidente</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
<p>201 rows × 6 columns</p>
</div>



### Verificar y remover valores NAN


```python
dfaccidentes.isnull().sum()
```




    idFecha             0
    TipoEquipo          0
    departamento        1
    municipio           3
    categoria           0
    numeroAccidentes    0
    dtype: int64



### Análisis de cada uno de los valores nulos

Primero se identifico la variable municipio la cual contenia 3 valores nulos, esta se corrigio volviendo a la fuente de datos e identificando el municipio al que pertenecia ese accidente, este error se genero a la hora de la descarga y manejo de los datos desde su feunte primaria.

### Identificación de los index nulos en la  variable municipio


```python
nan_index = dfaccidentes[dfaccidentes['municipio'].isnull()==True].index.tolist()
nan_index 
```




    [32, 80, 84]



#### INDEX = 32


```python
dfaccidentes[32:33]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>32</th>
      <td>2012</td>
      <td>A318</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
</div>




```python
dfaccidentes.loc[32, 'departamento'] = 'Cundinamarca'
dfaccidentes.loc[32, 'municipio'] = 'Bogotá'
dfaccidentes[32:33]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>32</th>
      <td>2012</td>
      <td>A318</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
</div>



#### INDEX = 80


```python
dfaccidentes[80:81]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>80</th>
      <td>2016</td>
      <td>A330</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
</div>




```python
dfaccidentes.loc[80, 'municipio'] = 'Bogotá'
dfaccidentes[80:81]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>80</th>
      <td>2016</td>
      <td>A330</td>
      <td>Bogotá D.C.</td>
      <td>Bogotá</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
</div>



#### INDEX = 84


```python
dfaccidentes[84:85]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>84</th>
      <td>2016</td>
      <td>B732</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
</div>




```python
dfaccidentes.loc[84, 'municipio'] = 'Bogotá'
dfaccidentes[84:85]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>84</th>
      <td>2016</td>
      <td>B732</td>
      <td>Bogotá D.C.</td>
      <td>Bogotá</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
</div>



### Identificación de los index nulos en la  variable Departamento


```python
nan_index = dfaccidentes[dfaccidentes['departamento'].isnull()==True].index.tolist()
nan_index 
```




    [47]




```python
dfaccidentes[47:48]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>47</th>
      <td>2013</td>
      <td>D328/JS41</td>
      <td>None</td>
      <td>Fix Peque</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
</div>




```python
dfaccidentes.loc[47, 'municipio'] = 'Carepa'
dfaccidentes.loc[47, 'departamento'] = 'Antioquia'
dfaccidentes[47:48]
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>categoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>47</th>
      <td>2013</td>
      <td>D328/JS41</td>
      <td>Antioquia</td>
      <td>Carepa</td>
      <td>Incidente Grave</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
</div>



### Verifiamos que no queden valores Nulos


```python
dfaccidentes.isnull().sum()
```




    idFecha             0
    TipoEquipo          0
    departamento        0
    municipio           0
    categoria           0
    numeroAccidentes    0
    dtype: int64



### Verificar duplicados y eliminar duplicados


```python
dfaccidentes.duplicated().sum()
```




    6



### Eliminamos los valores duplicados


```python
dfaccidentes = dfaccidentes.drop_duplicates()
dfaccidentes.duplicated().sum()
```




    0



### Análisis de la fuente de datos

A continuación se cuenta con los datos seleccionados para la integración de esta fuente. Como primera variable o columna tenemos el **idFecha** la cual hace referencia a la concatenación del año y el mes en que ocurrio el accidente, siguiente 2 columnas se refiera al **año** y **mes** anteriormente descrito. En la cuarta columna se cuenta con la **matrícula** del avion, seguida de tu **tipoEquipo** el cual determiina el tipo de aeronave que se utilizo. Por ultimo para resaltar esta el **municipio**, **departamento**, **categoria** y **numero de accidente**, las cuales nos ayudaran a definir en donde, si fue un accidente grave y la cantidad por avion.


```python
dfaccidentes.info()
```

    <class 'pandas.core.frame.DataFrame'>
    Int64Index: 195 entries, 0 to 200
    Data columns (total 6 columns):
     #   Column            Non-Null Count  Dtype 
    ---  ------            --------------  ----- 
     0   idFecha           195 non-null    int32 
     1   TipoEquipo        195 non-null    object
     2   departamento      195 non-null    object
     3   municipio         195 non-null    object
     4   categoria         195 non-null    object
     5   numeroAccidentes  195 non-null    int64 
    dtypes: int32(1), int64(1), object(4)
    memory usage: 9.9+ KB


### Número de TipoEquipo y distribución


```python
print('Total de TipoEquipo unicas', len(dfaccidentes.TipoEquipo.unique()))
pd.DataFrame(dfaccidentes['TipoEquipo'].value_counts()).join(dfaccidentes['TipoEquipo'].value_counts(normalize=True), lsuffix='_')
```

    Total de TipoEquipo unicas 69






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>TipoEquipo_</th>
      <th>TipoEquipo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>C188</th>
      <td>28</td>
      <td>0.143590</td>
    </tr>
    <tr>
      <th>PA28</th>
      <td>15</td>
      <td>0.076923</td>
    </tr>
    <tr>
      <th>C172</th>
      <td>13</td>
      <td>0.066667</td>
    </tr>
    <tr>
      <th>B206</th>
      <td>11</td>
      <td>0.056410</td>
    </tr>
    <tr>
      <th>C206</th>
      <td>10</td>
      <td>0.051282</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>PA38</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>R22</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>BE40</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>B350</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>B722</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
  </tbody>
</table>
<p>69 rows × 2 columns</p>
</div>



### Remplazo de valores de TipoEquipo que tengan dos nombres dejando unicamente el primero


```python
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('B222/H500','B222')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('A320/JS41','A320')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('PA31/AT29','PA31')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('C188/C303','C188')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('A320/A320','A320')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('D328/JS41','D328')
```

### Número de departamento y distribución


```python
print('Total de departamentos unicos', len(dfaccidentes.departamento.unique()))
pd.DataFrame(dfaccidentes['departamento'].value_counts()).join(dfaccidentes['departamento'].value_counts(normalize=True), lsuffix='_')
```

    Total de departamentos unicos 49






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>departamento_</th>
      <th>departamento</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>Cundinamarca</th>
      <td>20</td>
      <td>0.102564</td>
    </tr>
    <tr>
      <th>Meta</th>
      <td>18</td>
      <td>0.092308</td>
    </tr>
    <tr>
      <th>Antioquia</th>
      <td>16</td>
      <td>0.082051</td>
    </tr>
    <tr>
      <th>Valle Del Cauca</th>
      <td>11</td>
      <td>0.056410</td>
    </tr>
    <tr>
      <th>Santander</th>
      <td>11</td>
      <td>0.056410</td>
    </tr>
    <tr>
      <th>Tolima</th>
      <td>10</td>
      <td>0.051282</td>
    </tr>
    <tr>
      <th>Magdalena</th>
      <td>9</td>
      <td>0.046154</td>
    </tr>
    <tr>
      <th>Meta</th>
      <td>7</td>
      <td>0.035897</td>
    </tr>
    <tr>
      <th>Casanare</th>
      <td>5</td>
      <td>0.025641</td>
    </tr>
    <tr>
      <th>Choco</th>
      <td>5</td>
      <td>0.025641</td>
    </tr>
    <tr>
      <th>Vichada</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>Chocó</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>Putumayo</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>Antioquia</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>Cesar</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>Vaupés</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>Bogotá D.C.</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>Guajira</th>
      <td>3</td>
      <td>0.015385</td>
    </tr>
    <tr>
      <th>Casanare</th>
      <td>3</td>
      <td>0.015385</td>
    </tr>
    <tr>
      <th>Norte de Santander</th>
      <td>3</td>
      <td>0.015385</td>
    </tr>
    <tr>
      <th>Guaviare</th>
      <td>3</td>
      <td>0.015385</td>
    </tr>
    <tr>
      <th>Antioquía</th>
      <td>3</td>
      <td>0.015385</td>
    </tr>
    <tr>
      <th>Arauca</th>
      <td>3</td>
      <td>0.015385</td>
    </tr>
    <tr>
      <th>Vaupes</th>
      <td>3</td>
      <td>0.015385</td>
    </tr>
    <tr>
      <th>Cauca</th>
      <td>3</td>
      <td>0.015385</td>
    </tr>
    <tr>
      <th>Tolima</th>
      <td>2</td>
      <td>0.010256</td>
    </tr>
    <tr>
      <th>Santander</th>
      <td>2</td>
      <td>0.010256</td>
    </tr>
    <tr>
      <th>Caqueta</th>
      <td>2</td>
      <td>0.010256</td>
    </tr>
    <tr>
      <th>Magdalena</th>
      <td>2</td>
      <td>0.010256</td>
    </tr>
    <tr>
      <th>Boyacá</th>
      <td>2</td>
      <td>0.010256</td>
    </tr>
    <tr>
      <th>Bolivar</th>
      <td>2</td>
      <td>0.010256</td>
    </tr>
    <tr>
      <th>Valle del Cauca</th>
      <td>2</td>
      <td>0.010256</td>
    </tr>
    <tr>
      <th>Valle del Cauca</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Mitú</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Quindío</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Cesar</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Antioquia</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Panama</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Boyacá</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Boyaca</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>San Andres Islas</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Atlántico</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Huila</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Trinidad y Tobago</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Atlantico</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Afganistan</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Caldas</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Norte De Santander</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Vichada</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
  </tbody>
</table>
</div>



### Número de municipio y distribución



```python
print('Total de municipios unicos', len(dfaccidentes.municipio.unique()))
pd.DataFrame(dfaccidentes['municipio'].value_counts()).join(dfaccidentes['municipio'].value_counts(normalize=True), lsuffix='_')
```

    Total de municipios unicos 136






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>municipio_</th>
      <th>municipio</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>Villavicencio</th>
      <td>7</td>
      <td>0.035897</td>
    </tr>
    <tr>
      <th>Chia</th>
      <td>7</td>
      <td>0.035897</td>
    </tr>
    <tr>
      <th>Bogotá</th>
      <td>7</td>
      <td>0.035897</td>
    </tr>
    <tr>
      <th>Rionegro</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>Barrancabermeja</th>
      <td>4</td>
      <td>0.020513</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>El Bagre</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>FL450_</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>FL370</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>Bahía Solano</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
    <tr>
      <th>La Unión</th>
      <td>1</td>
      <td>0.005128</td>
    </tr>
  </tbody>
</table>
<p>136 rows × 2 columns</p>
</div>



### Número de categoria y distribución



```python
print('Total de categorias unicas', len(dfaccidentes.categoria.unique()))
pd.DataFrame(dfaccidentes['categoria'].value_counts()).join(dfaccidentes['categoria'].value_counts(normalize=True), lsuffix='_')
```

    Total de categorias unicas 2






<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>categoria_</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>Accidente</th>
      <td>113</td>
      <td>0.579487</td>
    </tr>
    <tr>
      <th>Incidente Grave</th>
      <td>82</td>
      <td>0.420513</td>
    </tr>
  </tbody>
</table>
</div>



### Forma de los datos final


```python

print(f'row_number: {dfaccidentes.shape[0]} ,', f'columns_number: {dfaccidentes.shape[1]}')
```

    row_number: 195 , columns_number: 6


### Modelo multidimensional con integración de fuente Accidentes

De manera paralela se adelantaba la definición gráfica del modelo en la aplicación GenMyModel, con el objetivo de actualizar la estructura de tablas dimensión y de hechos contenida en la iteración anterior.

Este proceso incluyó actualizar para el modelo una nueva tabla de hechos **“HechoAccidentes”** con todos los atributos útiles anteriormente perfilados y analizados.

Las nuevas asociaciones para la tabla de hechos **“HechoAccidentes”** consiste en relacionar el atributo  **“idEquipo”** con su homónimo en la dimensión **“Equipo”**. 


<img src="modelofinal.png">

### Proceso ETL
### Creación Tabla Hechos Accidentes


```python
equipo = spark.read.load("./Datos_semana_6/Equipo.csv", format = "csv", sep = ",", inferSchema = "true", header = "true", encoding= 'UTF-8')
```

### Tabla - Dimensión Equipo Actualizada

Tabla Equipo Antigua


```python
dfequipo = equipo.toPandas()
dfequipo = dfequipo.drop(['idEquipo'], axis=1)
dfequipo
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>tipoEquipo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>B737</td>
    </tr>
    <tr>
      <th>1</th>
      <td>DH8D</td>
    </tr>
    <tr>
      <th>2</th>
      <td>F10</td>
    </tr>
    <tr>
      <th>3</th>
      <td>F50</td>
    </tr>
    <tr>
      <th>4</th>
      <td>JS41</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
    </tr>
    <tr>
      <th>106</th>
      <td>AT4</td>
    </tr>
    <tr>
      <th>107</th>
      <td>B743</td>
    </tr>
    <tr>
      <th>108</th>
      <td>DC10</td>
    </tr>
    <tr>
      <th>109</th>
      <td>PA36</td>
    </tr>
    <tr>
      <th>110</th>
      <td>B738</td>
    </tr>
  </tbody>
</table>
<p>111 rows × 1 columns</p>
</div>



Tabla Equipo Nueva y concatenación de datos anteriores


```python
Equipo = dfaccidentes[['TipoEquipo']]
lista = Equipo['TipoEquipo'].unique().tolist()
Equipo = pd.DataFrame(lista, columns=['TipoEquipo'])
Equipo.columns = ['tipoEquipo']
Equipo = pd.concat([dfequipo, Equipo], axis=0)

```

Dimensión Equipo


```python
lista = Equipo['tipoEquipo'].unique().tolist()
Equipo = pd.DataFrame(lista, columns=['tipoEquipo'])
Equipo['idEquipo'] = Equipo.index
Equipo.columns = ['tipoEquipo','idEquipo']
Equipo = Equipo[['idEquipo','tipoEquipo']]
Equipo
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idEquipo</th>
      <th>tipoEquipo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>B737</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>DH8D</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2</td>
      <td>F10</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3</td>
      <td>F50</td>
    </tr>
    <tr>
      <th>4</th>
      <td>4</td>
      <td>JS41</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>137</th>
      <td>137</td>
      <td>M20J</td>
    </tr>
    <tr>
      <th>138</th>
      <td>138</td>
      <td>BE60</td>
    </tr>
    <tr>
      <th>139</th>
      <td>139</td>
      <td>AEST</td>
    </tr>
    <tr>
      <th>140</th>
      <td>140</td>
      <td>B06</td>
    </tr>
    <tr>
      <th>141</th>
      <td>141</td>
      <td>RJ85</td>
    </tr>
  </tbody>
</table>
<p>142 rows × 2 columns</p>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
Equipo.to_csv('Equipo.csv', sep=',', index=False, encoding='utf-8')
```

### Tabla - Dimensión Municipio


```python
municipio = dfaccidentes[['municipio']]
lista = municipio['municipio'].unique().tolist()
municipio = pd.DataFrame(lista, columns=['municipio'])
municipio['idmunicipio'] = municipio.index
municipio.columns = ['municipio', 'idMunicipio']
municipio = municipio[['idMunicipio','municipio']]
municipio
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idMunicipio</th>
      <th>municipio</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>Cienaga</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>Bogotá</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2</td>
      <td>Tibu</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3</td>
      <td>Vista Hermosa</td>
    </tr>
    <tr>
      <th>4</th>
      <td>4</td>
      <td>Manizales</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>131</th>
      <td>131</td>
      <td>Fredonia</td>
    </tr>
    <tr>
      <th>132</th>
      <td>132</td>
      <td>Orocué</td>
    </tr>
    <tr>
      <th>133</th>
      <td>133</td>
      <td>Obando</td>
    </tr>
    <tr>
      <th>134</th>
      <td>134</td>
      <td>Becerril</td>
    </tr>
    <tr>
      <th>135</th>
      <td>135</td>
      <td>La Unión</td>
    </tr>
  </tbody>
</table>
<p>136 rows × 2 columns</p>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
municipio.to_csv('Municipio.csv', sep=',', index=False, encoding='utf-8')
```

### Tabla - Dimensión Departamento


```python
departamento = dfaccidentes[['departamento']]
lista = departamento['departamento'].unique().tolist()
departamento = pd.DataFrame(lista, columns=['departamento'])
departamento['idDepartamento'] = departamento.index
departamento.columns = ['departamento', 'idDepartamento']
departamento = departamento[['idDepartamento','departamento']]
departamento
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idDepartamento</th>
      <th>departamento</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>Magdalena</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>Cundinamarca</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2</td>
      <td>Norte De Santander</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3</td>
      <td>Meta</td>
    </tr>
    <tr>
      <th>4</th>
      <td>4</td>
      <td>Caldas</td>
    </tr>
    <tr>
      <th>5</th>
      <td>5</td>
      <td>Bolivar</td>
    </tr>
    <tr>
      <th>6</th>
      <td>6</td>
      <td>Vaupes</td>
    </tr>
    <tr>
      <th>7</th>
      <td>7</td>
      <td>Vichada</td>
    </tr>
    <tr>
      <th>8</th>
      <td>8</td>
      <td>Valle Del Cauca</td>
    </tr>
    <tr>
      <th>9</th>
      <td>9</td>
      <td>Tolima</td>
    </tr>
    <tr>
      <th>10</th>
      <td>10</td>
      <td>Antioquia</td>
    </tr>
    <tr>
      <th>11</th>
      <td>11</td>
      <td>Afganistan</td>
    </tr>
    <tr>
      <th>12</th>
      <td>12</td>
      <td>Putumayo</td>
    </tr>
    <tr>
      <th>13</th>
      <td>13</td>
      <td>Arauca</td>
    </tr>
    <tr>
      <th>14</th>
      <td>14</td>
      <td>Cesar</td>
    </tr>
    <tr>
      <th>15</th>
      <td>15</td>
      <td>Choco</td>
    </tr>
    <tr>
      <th>16</th>
      <td>16</td>
      <td>Atlantico</td>
    </tr>
    <tr>
      <th>17</th>
      <td>17</td>
      <td>Caqueta</td>
    </tr>
    <tr>
      <th>18</th>
      <td>18</td>
      <td>Santander</td>
    </tr>
    <tr>
      <th>19</th>
      <td>19</td>
      <td>Guaviare</td>
    </tr>
    <tr>
      <th>20</th>
      <td>20</td>
      <td>Chocó</td>
    </tr>
    <tr>
      <th>21</th>
      <td>21</td>
      <td>Bogotá D.C.</td>
    </tr>
    <tr>
      <th>22</th>
      <td>22</td>
      <td>Boyacá</td>
    </tr>
    <tr>
      <th>23</th>
      <td>23</td>
      <td>Trinidad y Tobago</td>
    </tr>
    <tr>
      <th>24</th>
      <td>24</td>
      <td>Boyacá</td>
    </tr>
    <tr>
      <th>25</th>
      <td>25</td>
      <td>Tolima</td>
    </tr>
    <tr>
      <th>26</th>
      <td>26</td>
      <td>Casanare</td>
    </tr>
    <tr>
      <th>27</th>
      <td>27</td>
      <td>Antioquia</td>
    </tr>
    <tr>
      <th>28</th>
      <td>28</td>
      <td>Magdalena</td>
    </tr>
    <tr>
      <th>29</th>
      <td>29</td>
      <td>Huila</td>
    </tr>
    <tr>
      <th>30</th>
      <td>30</td>
      <td>Meta</td>
    </tr>
    <tr>
      <th>31</th>
      <td>31</td>
      <td>Atlántico</td>
    </tr>
    <tr>
      <th>32</th>
      <td>32</td>
      <td>San Andres Islas</td>
    </tr>
    <tr>
      <th>33</th>
      <td>33</td>
      <td>Casanare</td>
    </tr>
    <tr>
      <th>34</th>
      <td>34</td>
      <td>Vaupés</td>
    </tr>
    <tr>
      <th>35</th>
      <td>35</td>
      <td>Norte de Santander</td>
    </tr>
    <tr>
      <th>36</th>
      <td>36</td>
      <td>Boyaca</td>
    </tr>
    <tr>
      <th>37</th>
      <td>37</td>
      <td>Cauca</td>
    </tr>
    <tr>
      <th>38</th>
      <td>38</td>
      <td>Antioquía</td>
    </tr>
    <tr>
      <th>39</th>
      <td>39</td>
      <td>Panama</td>
    </tr>
    <tr>
      <th>40</th>
      <td>40</td>
      <td>Guajira</td>
    </tr>
    <tr>
      <th>41</th>
      <td>41</td>
      <td>Mitú</td>
    </tr>
    <tr>
      <th>42</th>
      <td>42</td>
      <td>Valle del Cauca</td>
    </tr>
    <tr>
      <th>43</th>
      <td>43</td>
      <td>Quindío</td>
    </tr>
    <tr>
      <th>44</th>
      <td>44</td>
      <td>Santander</td>
    </tr>
    <tr>
      <th>45</th>
      <td>45</td>
      <td>Valle del Cauca</td>
    </tr>
    <tr>
      <th>46</th>
      <td>46</td>
      <td>Cesar</td>
    </tr>
    <tr>
      <th>47</th>
      <td>47</td>
      <td>Antioquia</td>
    </tr>
    <tr>
      <th>48</th>
      <td>48</td>
      <td>Vichada</td>
    </tr>
  </tbody>
</table>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
departamento.to_csv('Departamento.csv', sep=',', index=False, encoding='utf-8')
```

### Tabla - Dimensión Categoría


```python
categoria = dfaccidentes[['categoria']]
lista = categoria['categoria'].unique().tolist()
categoria = pd.DataFrame(lista, columns=['categoria'])
categoria['idCategoria'] = categoria.index
categoria.columns = ['categoria', 'idCategoria']
categoria = categoria[['idCategoria','categoria']]
categoria
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idCategoria</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>Accidente</td>
    </tr>
  </tbody>
</table>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
categoria.to_csv('Categoria.csv', sep=',', index=False, encoding='utf-8')
```

### Integración de dimensiones en la tabla de hechos accidentes

#### Integración idEquipo


```python
dfaccidentes['idEquipo'] = ''

for i, r in dfaccidentes.iterrows():
    equipo = r['TipoEquipo']
    for index, row in Equipo.iterrows():
        relacion = row['tipoEquipo']
        if  equipo == relacion:
            id = row['idEquipo']
            dfaccidentes['idEquipo'][i] = id
```

#### Integración idCategoria


```python
dfaccidentes['idCategoria'] = ''

for i, r in dfaccidentes.iterrows():
    equipo = r['categoria']
    for index, row in categoria.iterrows():
        relacion = row['categoria']
        if  equipo == relacion:
            id = row['idCategoria']
            dfaccidentes['idCategoria'][i] = id
```

#### Integración idMunicipio


```python
dfaccidentes['idMunicipio'] = ''

for i, r in dfaccidentes.iterrows():
    equipo = r['municipio']
    for index, row in municipio.iterrows():
        relacion = row['municipio']
        if  equipo == relacion:
            id = row['idMunicipio']
            dfaccidentes['idMunicipio'][i] = id
```

#### Integración idDepartamento


```python
dfaccidentes['idDepartamento'] = ''

for i, r in dfaccidentes.iterrows():
    equipo = r['departamento']
    for index, row in departamento.iterrows():
        relacion = row['departamento']
        if  equipo == relacion:
            id = row['idDepartamento']
            dfaccidentes['idDepartamento'][i] = id
```

### Tabla de hechos accidentes


```python
dfaccidentes['idAccidente'] = dfaccidentes.index
dfaccidentes = dfaccidentes[['idAccidente','idEquipo','idFecha','idMunicipio','idDepartamento', 'idCategoria','numeroAccidentes']]
dfaccidentes
```





<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idAccidente</th>
      <th>idEquipo</th>
      <th>idFecha</th>
      <th>idMunicipio</th>
      <th>idDepartamento</th>
      <th>idCategoria</th>
      <th>numeroAccidentes</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>0</td>
      <td>111</td>
      <td>2010</td>
      <td>0</td>
      <td>0</td>
      <td>0</td>
      <td>1</td>
    </tr>
    <tr>
      <th>1</th>
      <td>1</td>
      <td>80</td>
      <td>2010</td>
      <td>1</td>
      <td>1</td>
      <td>0</td>
      <td>1</td>
    </tr>
    <tr>
      <th>2</th>
      <td>2</td>
      <td>112</td>
      <td>2010</td>
      <td>2</td>
      <td>2</td>
      <td>0</td>
      <td>1</td>
    </tr>
    <tr>
      <th>3</th>
      <td>3</td>
      <td>60</td>
      <td>2010</td>
      <td>3</td>
      <td>3</td>
      <td>0</td>
      <td>1</td>
    </tr>
    <tr>
      <th>4</th>
      <td>4</td>
      <td>112</td>
      <td>2010</td>
      <td>4</td>
      <td>4</td>
      <td>0</td>
      <td>1</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>194</th>
      <td>194</td>
      <td>140</td>
      <td>2016</td>
      <td>134</td>
      <td>46</td>
      <td>1</td>
      <td>1</td>
    </tr>
    <tr>
      <th>195</th>
      <td>195</td>
      <td>18</td>
      <td>2016</td>
      <td>28</td>
      <td>30</td>
      <td>1</td>
      <td>1</td>
    </tr>
    <tr>
      <th>196</th>
      <td>196</td>
      <td>141</td>
      <td>2016</td>
      <td>135</td>
      <td>47</td>
      <td>1</td>
      <td>1</td>
    </tr>
    <tr>
      <th>199</th>
      <td>199</td>
      <td>16</td>
      <td>2016</td>
      <td>28</td>
      <td>30</td>
      <td>1</td>
      <td>1</td>
    </tr>
    <tr>
      <th>200</th>
      <td>200</td>
      <td>5</td>
      <td>2016</td>
      <td>39</td>
      <td>48</td>
      <td>1</td>
      <td>1</td>
    </tr>
  </tbody>
</table>
<p>195 rows × 7 columns</p>
</div>



### Exportación de datos .CSV para cargarlos a SQL SERVER


```python
dfaccidentes.to_csv('HechoAccidentes.csv', sep=',', index=False)
```
----------
# Análisis
Una vez integrados los datos en un modelo funcional en la Semana 7 el cliente (Infraestructura Visible) a través de su coordinador General, el Dr. Mauricio Vazquez, allegó nueva información referente a las bases de datos y los intereses adicionales en información de valor. Una vez realizado el correspondiente proceso de perfilamiento y filtrado de datos ausentes, datos No Numéricos (NaN), Tipos de dato no diferenciados entre registros, entre otros errores de las tablas, para esta nueva iteración logramos el incremento de registros de acuerdo con la siguiente tabla: 

| Tabla            | Cantidad Registros anteriores | Cantidad Registros Nuevos | Fechas de Registro Anterior | Fechas de Registro Nuevo | Incremento | Observaciones            |
| ---------------- | ----------------------------- | ------------------------- | --------------------------- | ------------------------ | ---------- | ------------------------ |
| Aeropuertos      | 863                           | 1461                      | 2014-2016                   | 2014-2018                | 598        | Aeropuertos con Historia |
| Vuelos           | 82559                         | 96346                     | 2010-2016                   | 2010-2018                | 13787      | Nacional e Internacional |
| Accidentalidad   | 0                             | 85                        | 2010-2018                   | 2010-2018                | 85         | Nueva Fuente             |
|   Incidentalidad | 0                             | 110                       | 2010-2018                   | 2010-2018                | 110        | Nueva Fuente             |

Esto permitió generar una nueva dimensión “categoría” que filtraba los datos en el modelo de acuerdo con el tipo de aeropuerto y el tipo de “tráfico”. 

Todo lo anterior a través de modificaciones y perfilamiento de los datos usando PySpark, Pandas y Phyton.

Una vez implementado el modelo se procedió a realizar el tablero de control para el cumplimiento del entregable de la Semana 8; y pese al compromiso establecido en la matriz para esta última entrega que establecía un Análisis OLAP para algunas de los análisis de interés se decidió migrar algunas Aplicaciones de despliegue para mostrar los resultados del Ejercicio y mantener el Análisis OLAP de la anterior iteración para el proceso de Negocios ACCIDENTALIDAD. Cumpliendo además con la priorización de los análisis esperados. Análisis que fueron reevaluados con base en los resultados del modelo y los análisis desplegables en un único entregable como Tablero de Control.

![Grafica1](https://github.com/majobaqueroj26/Recursos/blob/main/WhatsApp%20Image%202021-12-05%20at%2011.19.37%20PM.jpeg "Grafica1")


![Grafica2](https://github.com/majobaqueroj26/Recursos/blob/main/WhatsApp%20Image%202021-12-05%20at%2011.19.51%20PM.jpeg "Grafica2")


Finalmente en cumplimiento de los compromisos con infraestructura Visible se formuló el siguiente tablero de control, presentado a la junta directiva a través de un video disponible en el siguiente Link: https://youtu.be/Vxq27RqgS-c

![Grafica3](https://github.com/majobaqueroj26/Recursos/blob/main/WhatsApp%20Image%202021-12-05%20at%2011.25.05%20PM.jpeg "Grafica3")

De acuerdo con el tablero anterior fue posible visualizar Información de interés para el cliente, en donde se despliegan datos de disponibilidad e infraestructura y vuelos, el aprovechamiento de este un una diferencia visual entre ambas métricas que entrega como resultados en este caso en particular.

Para el Departamento de Valle del Cauca, entre el año 2013 y 2017 más de 74 mil vuelos (dato redondeado propio de las tarjetas de visualización) y 9 millones de sillas ofrecidas de las cuales solo 7 millones fueron usadas. Es decir un desaprovechamiento equivalente al 25%. No obstante en carga las métricas entregan un dato más grave aún con un desaprovechamiento de entre el 79 y el 89% para el lapso visualizado. Aunque como datos alentadores la tendencia para las anualidades 2017 en adelante era decreciente. 

Por otro lado información de valor, de acuerdo con el Sprint de más  alta priorización para el equipo analista: La cantidad de accidentes a nivel nacional en el periodo en mención, segmentando los 195 eventos (entre Accidentes e Incidentes Graves) por tipo de aeronave 
comprometida en el evento.

A partir de esta matriz priorizamos usando un promedio entre indicadores de Factibilidad e Impacto del resultado esperado, los esfuerzos del grupo de analistas. Encontrando que aquellos asociados a la accidentalidad de las aeronaves por tener una función preventiva y práctica para la toma de decisiones tiene prelación sobre las demás preguntas de negocio. 

En este caso procedimos a efectuar un análisis OLAP sobre los equipos de mayor accidentalidad en Colombia, su Origen de vuelo y su tasa de accidentalidad e incidentalidad grave entre los años 2010 y 2016.

De allí encontramos información realmente útil para el tomador de decisiones. La tasa general de accidentalidad en Colombia entre los años analizados es de 9,50832-5. Es decir de los 1’188.433 vuelos del periodo en mención, por cada 14493,08 vuelos, un vuelo sufrió un accidente (un total de 82). Este ejercicio podría ser replicable a cada departamento del país registrado. En este caso el de mayor accidentalidad es el departamento del Meta con 15 accidentes en solo 7 años de registros. 

En el caso de la incidentalidad los datos son similares. Del mismo número de vuelos totales la tasa de incidentalidad grave es de: 6,899-5   . Donde por cada 6094 vuelos uno de ellos se incidenta para un total de 195 incidentes en el periodo de análisis. 

Siendo para este caso el Departamento de mayor incidentalidad grave, Bogotá D.C, (se cuenta como un departamento de acuerdo con las estadísticas de la Aeronáutica civil) con 7 eventos. 

![Grafica4](https://github.com/majobaqueroj26/Recursos/blob/main/WhatsApp%20Image%202021-12-05%20at%2011.26.19%20PM.jpeg "Grafica4")

Por otro lado, las estadísticas del análisis nos muestran que el equipo de mayor accidentalidad es el C188 con 22 accidentes y 7 incidentes. En el caso de la incidentalidad grave el de mayor cantidad de eventos es el PA28 con 15 casos reportados entre incidentes y accidentes.

![Grafica5](https://github.com/majobaqueroj26/Recursos/blob/main/WhatsApp%20Image%202021-12-05%20at%2011.26.19%20PM%20(1).jpeg "Grafica5")

Estas aeronaves, si se verifica en fuentes abiertas corresponden al Cessna 188, una familia de aviones ligeros agrícolas de ala baja fabricados entre 1966 y 1983 por la constructora aeronáutica Cessna Aircraft Company. Y en el caso del Piper PA-28 Cherokee es una familia de aviones livianos, monomotores, de dos y cuatro plazas, fabricados desde 1960 y que siguen produciéndose en las instalaciones de The New Piper Aircraft Company. Siendo uno de los aviones más fabricados de la historia y un avión de entrenamiento muy popular.

Esto entrega información útil para el tomador de decisiones quién pudiendo ser quien genera políticas públicas para la prevención de accidentes, podría endurecer los requisitos de mantenimiento, técnicos y de licenciamiento para las aeronaves de más alta tasa de accidentalidad. Para esta iteración los C188, el PA28, el C206, mayormente usados en actividades agrícolas y de entrenamiento de vuelo. Conocer esta información podría prevenir accidentes graves futuros que ponen en riesgo no solo la vida de pasajeros y usuarios, sino también la mantenibilidad de las rutas, cielos más seguros y rutas disponibles para las necesidades de la población a través del fortalecimiento de la red de controladores aéreos en ciertas regiones del país, con personal, capacitación, equipos de comunicaciones, radares de control e infraestructura de mayor robustez que mitigue y prevenga la accidentalidad aérea en el país.
