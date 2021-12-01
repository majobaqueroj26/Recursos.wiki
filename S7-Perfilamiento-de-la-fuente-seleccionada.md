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
!pip install pandas
```

    Requirement already satisfied: pandas in /Users/majo/opt/anaconda3/envs/Modelo_ETL/lib/python3.8/site-packages (1.3.4)
    Requirement already satisfied: python-dateutil>=2.7.3 in /Users/majo/opt/anaconda3/envs/Modelo_ETL/lib/python3.8/site-packages (from pandas) (2.8.2)
    Requirement already satisfied: numpy>=1.17.3 in /Users/majo/opt/anaconda3/envs/Modelo_ETL/lib/python3.8/site-packages (from pandas) (1.21.4)
    Requirement already satisfied: pytz>=2017.3 in /Users/majo/opt/anaconda3/envs/Modelo_ETL/lib/python3.8/site-packages (from pandas) (2021.3)
    Requirement already satisfied: six>=1.5 in /Users/majo/opt/anaconda3/envs/Modelo_ETL/lib/python3.8/site-packages (from python-dateutil>=2.7.3->pandas) (1.16.0)



```python
spark_context = SparkContext()
sql_context = SQLContext(spark_context)
spark = sql_context.sparkSession
spark.sparkContext.setLogLevel("WARN")
```

    Using Spark's default log4j profile: org/apache/spark/log4j-defaults.properties
    Setting default log level to "WARN".
    To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
    21/11/30 19:17:48 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable


# Integreación de fuentes de datos 
## Perfilamiento y Transformación de los Datos
## Accidentes
 Realizaremos un análisis exploratorio del conjunto de datos del archivo vuelos y obtendremos algunas observaciones.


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
     |-- Matr_cula: string (nullable = true)
     |-- Designador: string (nullable = true)
     |-- Departamento: string (nullable = true)
     |-- Municipio: string (nullable = true)
     |-- Referencia: string (nullable = true)
     |-- InformeFinal: string (nullable = true)
     |-- Categoria: string (nullable = true)
    



```python
accidentes.toPandas()
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>Ano</th>
      <th>Fecha</th>
      <th>Matr_cula</th>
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



### Selección y Organización de datos

A partir de los objetivos del analisis y el modelo propuesto, se selecciona las variables o columnas a tener en cuenta.


```python
accidentes = accidentes.selectExpr('Ano as idFecha', 'Matr_cula as matricula', 'Designador as TipoEquipo', 'Departamento as departamento',
                                    'Municipio as municipio', 'Referencia as referencias', 'InformeFinal as informeFinal', 'Categoria as categoria')
```


```python
accidentes.toPandas()
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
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



## Limpieza de datos



```python

dfaccidentes = accidentes.toPandas()
dfaccidentes['matricula'] =  dfaccidentes['matricula'].str.replace('_','')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('_','')
dfaccidentes['departamento'] =  dfaccidentes['departamento'].str.replace('_','')
#dfaccidentes['mes'] =  dfaccidentes['mes'].str.replace('_','')
#dfaccidentes['mes'] =  dfaccidentes['mes'].str.replace('[-,/]','') #\d+]
#dfaccidentes['mes'] = pd.to_datetime(dfaccidentes['mes'],format='%m')
dfaccidentes[60:120]
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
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
      <th>60</th>
      <td>2014</td>
      <td>HK907</td>
      <td>C180</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Ad. Guaymaral</td>
      <td>HK 907</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>61</th>
      <td>2014</td>
      <td>HK4287</td>
      <td>R22</td>
      <td>Antioquia</td>
      <td>Amagá</td>
      <td>Finca Los Pedregales</td>
      <td>HK 4287G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>62</th>
      <td>2014</td>
      <td>HK2399G</td>
      <td>PA28</td>
      <td>Valle Del Cauca</td>
      <td>Buga</td>
      <td>Cerro Niza</td>
      <td>HK 2399G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>63</th>
      <td>2014</td>
      <td>HK2978G</td>
      <td>PA28</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Ad. Flaminio Suarez Camacho</td>
      <td>HK 2978G</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>64</th>
      <td>2014</td>
      <td>HK4548</td>
      <td>JS32</td>
      <td>Chocó</td>
      <td>Bahía Solano</td>
      <td>Ad. Jose Celestino Mutis</td>
      <td>HK 4548</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>65</th>
      <td>2014</td>
      <td>HK1685G</td>
      <td>PA28</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Ad. Guaymaral</td>
      <td>HK 1685</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>66</th>
      <td>2015</td>
      <td>HK2127</td>
      <td>C182</td>
      <td>AD. Jose Maria Cordoba</td>
      <td>Rionegro</td>
      <td>Antioquia</td>
      <td>COL-15-04-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>67</th>
      <td>2015</td>
      <td>HK667</td>
      <td>PA25</td>
      <td>Vereda Canastos</td>
      <td>Espinal</td>
      <td>Tolima</td>
      <td>COL-15-05-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>68</th>
      <td>2015</td>
      <td>HK4262</td>
      <td>B727</td>
      <td>Aeropuerto El Dorado</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>COL-15-18-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>69</th>
      <td>2015</td>
      <td>HK4793</td>
      <td>C421</td>
      <td>Ad. Juan Jose Rondón</td>
      <td>Paipa</td>
      <td>Boyacá</td>
      <td>COL-15-24-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>70</th>
      <td>2015</td>
      <td>N973AV</td>
      <td>A330</td>
      <td>FIR TTZP</td>
      <td>FL370</td>
      <td>Trinidad y Tobago</td>
      <td>COL-15-27-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>71</th>
      <td>2015</td>
      <td>HK4756</td>
      <td>BE40</td>
      <td>CTR MDE</td>
      <td>FL450_</td>
      <td>Antioquia</td>
      <td>COL-15-30-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>72</th>
      <td>2015</td>
      <td>N188RU</td>
      <td>B350</td>
      <td>AD. Juan Jose Rondón</td>
      <td>Paipa</td>
      <td>Boyacá</td>
      <td>COL-15-32-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>73</th>
      <td>2015</td>
      <td>HK4788G</td>
      <td>C210</td>
      <td>AD. El Tomin</td>
      <td>El Bagre</td>
      <td>Antioquia</td>
      <td>COL-15-33-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>74</th>
      <td>2015</td>
      <td>HK1577G</td>
      <td>PA28</td>
      <td>AD. Guaymaral</td>
      <td>Cundinamarca</td>
      <td>None</td>
      <td>COL-15-34-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>75</th>
      <td>2015</td>
      <td>HK1820</td>
      <td>C188</td>
      <td>AD. El Vaticano</td>
      <td>Paratebueno</td>
      <td>Meta</td>
      <td>COL-15-49-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>76</th>
      <td>2015</td>
      <td>HK1892</td>
      <td>PA36</td>
      <td>Lote La Francisca</td>
      <td>Orihueca</td>
      <td>Magdalena</td>
      <td>COL-15-54-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>77</th>
      <td>2016</td>
      <td>HK1584G</td>
      <td>PA28</td>
      <td>Flandes</td>
      <td>Tolima</td>
      <td>None</td>
      <td>COL-16-02-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>78</th>
      <td>2016</td>
      <td>HK4901G</td>
      <td>C402</td>
      <td>Yopal</td>
      <td>Casanare</td>
      <td>None</td>
      <td>COL-16-03-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>79</th>
      <td>2016</td>
      <td>N963CH</td>
      <td>G150</td>
      <td>Rionegro</td>
      <td>Antioquia</td>
      <td>None</td>
      <td>COL-16-21-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>80</th>
      <td>2016</td>
      <td>N279AV</td>
      <td>A330</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>None</td>
      <td>COL-16-24-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>81</th>
      <td>2016</td>
      <td>HK5162</td>
      <td>AT301</td>
      <td>Ciénaga</td>
      <td>Magdalena</td>
      <td>None</td>
      <td>COL-16-30-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>82</th>
      <td>2016</td>
      <td>HK1791G</td>
      <td>PA28</td>
      <td>Neiva</td>
      <td>Huila</td>
      <td>None</td>
      <td>COL-16-33-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>83</th>
      <td>2016</td>
      <td>HK4854</td>
      <td>JS32</td>
      <td>Villavicencio</td>
      <td>Meta</td>
      <td>None</td>
      <td>COL-16-34-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>84</th>
      <td>2016</td>
      <td>HK5139</td>
      <td>B732</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>None</td>
      <td>COL-16-36-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>85</th>
      <td>2016</td>
      <td>HK4664G</td>
      <td>PA28</td>
      <td>Barranquilla</td>
      <td>Atlántico</td>
      <td>None</td>
      <td>COL-16-05-GIA</td>
      <td>Incidente Grave</td>
    </tr>
    <tr>
      <th>86</th>
      <td>2010</td>
      <td>HK2933</td>
      <td>C206</td>
      <td>Antioquia</td>
      <td>San Antonio De Prado</td>
      <td>Belen De Aguas Frias</td>
      <td>HK 2933</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>87</th>
      <td>2010</td>
      <td>HK3585</td>
      <td>C188</td>
      <td>Valle Del Cauca</td>
      <td>Guacar</td>
      <td>Pista La Base</td>
      <td>HK 3585</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>88</th>
      <td>2010</td>
      <td>HK4682</td>
      <td>B737</td>
      <td>San Andres Islas</td>
      <td>San Andres Islas</td>
      <td>Ad. Gustavo Rojas Pinilla</td>
      <td>HK 4682</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>89</th>
      <td>2010</td>
      <td>HK4631</td>
      <td>C172</td>
      <td>Santander</td>
      <td>Malaga</td>
      <td>None</td>
      <td>HK 4631</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>90</th>
      <td>2010</td>
      <td>HK1328</td>
      <td>PA28A</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Ad. Guaymaral</td>
      <td>HK 1328</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>91</th>
      <td>2010</td>
      <td>HK1548</td>
      <td>P28T</td>
      <td>Meta</td>
      <td>Villavicencio</td>
      <td>Vereda Cairo Medio</td>
      <td>HK 1548</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>92</th>
      <td>2010</td>
      <td>HK2076</td>
      <td>PA36</td>
      <td>Magdalena</td>
      <td>Cienaga</td>
      <td>Ad. La Lucha</td>
      <td>HK 2076</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>93</th>
      <td>2010</td>
      <td>HK2423</td>
      <td>C206</td>
      <td>Casanare</td>
      <td>Yopal</td>
      <td>Ad. German Alberto</td>
      <td>HK 2423</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>94</th>
      <td>2010</td>
      <td>HK3262</td>
      <td>B222/H500</td>
      <td>Tolima</td>
      <td>Chaparral</td>
      <td>Batallón N° 17 General Jose Domingo Caicedo</td>
      <td>HK 3262</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>95</th>
      <td>2010</td>
      <td>HK4326G</td>
      <td>AEROCOMP</td>
      <td>Valle Del Cauca</td>
      <td>Cartago</td>
      <td>Ad. Santa Ana</td>
      <td>HK 4326G</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>96</th>
      <td>2010</td>
      <td>HK4429</td>
      <td>PA34</td>
      <td>Casanare</td>
      <td>Aguazul</td>
      <td>Finca Ventanas</td>
      <td>HK 4429</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>97</th>
      <td>2010</td>
      <td>HK4536</td>
      <td>E145</td>
      <td>Vaupez</td>
      <td>Mitu</td>
      <td>Ad. Fabio Alberto Leon De Benthey</td>
      <td>HK 4536</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>98</th>
      <td>2010</td>
      <td>HK4700</td>
      <td>DC3</td>
      <td>Vichada</td>
      <td>Guerima</td>
      <td>Pista Guerma</td>
      <td>HK 4700</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>99</th>
      <td>2010</td>
      <td>XA-UNI</td>
      <td>B412</td>
      <td>Valle Del Cauca</td>
      <td>Cercanias Roldanillo</td>
      <td>None</td>
      <td>XA UNI</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>100</th>
      <td>2011</td>
      <td>HK1045</td>
      <td>C177</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Ad. Guaymaral</td>
      <td>HK 1045</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>101</th>
      <td>2011</td>
      <td>HK1084</td>
      <td>C182</td>
      <td>Guaviare</td>
      <td>Calamar</td>
      <td>None</td>
      <td>HK 1084</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>102</th>
      <td>2011</td>
      <td>HK1467</td>
      <td>C188</td>
      <td>Magdalena</td>
      <td>Santa Marta</td>
      <td>None</td>
      <td>HK 1467</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>103</th>
      <td>2011</td>
      <td>HK1526</td>
      <td>C206</td>
      <td>Cundinamarca</td>
      <td>Chia</td>
      <td>Cercanias Ad. Guaymaral</td>
      <td>HK 1526</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>104</th>
      <td>2011</td>
      <td>HK1635</td>
      <td>C188</td>
      <td>Meta</td>
      <td>Cabuyaro</td>
      <td>Finca Berlin</td>
      <td>HK 1635</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>105</th>
      <td>2011</td>
      <td>HK1987</td>
      <td>C188</td>
      <td>Cesar</td>
      <td>Bosconia</td>
      <td>Ad. La Palma</td>
      <td>HK 1987</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>106</th>
      <td>2011</td>
      <td>HK1978</td>
      <td>C188</td>
      <td>Meta</td>
      <td>Aeródromo Providencia</td>
      <td>None</td>
      <td>HK 1978</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>107</th>
      <td>2011</td>
      <td>HK2308G</td>
      <td>PA28</td>
      <td>Cundinamarca</td>
      <td>Chía</td>
      <td>Ad. Guaymaral</td>
      <td>HK 2308G</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>108</th>
      <td>2011</td>
      <td>HK2579G</td>
      <td>C152</td>
      <td>Cundinamarca</td>
      <td>Sopo</td>
      <td>Finca Arrayanes</td>
      <td>HK 2579G</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>109</th>
      <td>2011</td>
      <td>HK4448</td>
      <td>B206</td>
      <td>Norte de Santander</td>
      <td>El Alto</td>
      <td>None</td>
      <td>HK 4448</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>110</th>
      <td>2011</td>
      <td>HK4458</td>
      <td>PA34</td>
      <td>Antioquia</td>
      <td>Urrao</td>
      <td>Ad. Urrao</td>
      <td>HK 4458</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>111</th>
      <td>2011</td>
      <td>HK4594</td>
      <td>B206</td>
      <td>Santander</td>
      <td>Rionegro</td>
      <td>Vereda Galanes</td>
      <td>HK 4594</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>112</th>
      <td>2011</td>
      <td>HK4621</td>
      <td>B206</td>
      <td>Boyaca</td>
      <td>Tipacoque</td>
      <td>Vereda El Palmar</td>
      <td>HK 4621</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>113</th>
      <td>2011</td>
      <td>HK4696</td>
      <td>B206</td>
      <td>Cauca</td>
      <td>Argelia</td>
      <td>Municipio</td>
      <td>HK 4696</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>114</th>
      <td>2011</td>
      <td>HK4718</td>
      <td>B206</td>
      <td>Santander</td>
      <td>Puerto Wilches</td>
      <td>Cercanias Puerto Wilches</td>
      <td>HK 4718</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>115</th>
      <td>2011</td>
      <td>HK4764</td>
      <td>B206</td>
      <td>Magdalena</td>
      <td>Barranquilla</td>
      <td>Ad. Ernesto Cortissoz</td>
      <td>HK 4764</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>116</th>
      <td>2011</td>
      <td>N810AG</td>
      <td>R66</td>
      <td>Tolima</td>
      <td>Flandes</td>
      <td>Finca El Rosal</td>
      <td>N 810A</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>117</th>
      <td>2012</td>
      <td>HK1166G</td>
      <td>C185</td>
      <td>Cauca</td>
      <td>Guapi</td>
      <td>Cerro Munchique</td>
      <td>HK 1166G</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>118</th>
      <td>2012</td>
      <td>HK1441G</td>
      <td>C182</td>
      <td>Santander</td>
      <td>Barrancabermeja</td>
      <td>3NM al S de SKEJ</td>
      <td>HK 1441G</td>
      <td>Accidente</td>
    </tr>
    <tr>
      <th>119</th>
      <td>2012</td>
      <td>HK1477</td>
      <td>C188</td>
      <td>Casanare</td>
      <td>Villanueva</td>
      <td>Finca Malabares_</td>
      <td>HK 1477</td>
      <td>Accidente</td>
    </tr>
  </tbody>
</table>
</div>



### Se agrega columna de medida para la cantidad de accidentes


```python
dfaccidentes['numeroAccidentes'] = ''
dfaccidentes['numeroAccidentes'] = dfaccidentes['numeroAccidentes'].str.replace('', '1')
dfaccidentes['numeroAccidentes'] =dfaccidentes['numeroAccidentes'].astype(int)
dfaccidentes = dfaccidentes[['idFecha','matricula', 'TipoEquipo', 'departamento', 'municipio', 'informeFinal', 'categoria']]
dfaccidentes
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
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
    </tr>
    <tr>
      <th>196</th>
      <td>2016</td>
      <td>CP2933</td>
      <td>RJ85</td>
      <td>Antioquia</td>
      <td>La Unión</td>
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
      <td>Accidente</td>
    </tr>
    <tr>
      <th>199</th>
      <td>2016</td>
      <td>HK4672</td>
      <td>PA34</td>
      <td>Meta</td>
      <td>Villavicencio</td>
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
      <td>COL-16-40-GIA</td>
      <td>Accidente</td>
    </tr>
  </tbody>
</table>
<p>201 rows × 7 columns</p>
</div>



### Verificar y remover valores NAN


```python
dfaccidentes.isnull().sum()
```




    idFecha         0
    matricula       0
    TipoEquipo      0
    departamento    0
    municipio       3
    informeFinal    2
    categoria       0
    dtype: int64



### Analisis de cada uno de los valores Nulos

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




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>informeFinal</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>32</th>
      <td>2012</td>
      <td>N618MX</td>
      <td>A318</td>
      <td>Ruta Bog - BAQ (En Vuelo)</td>
      <td>None</td>
      <td>N 618MX</td>
      <td>Incidente Grave</td>
    </tr>
  </tbody>
</table>
</div>




```python
dfaccidentes.loc[32, 'departamento'] = 'Cundinamarca'
dfaccidentes.loc[32, 'municipio'] = 'Bogotá'
dfaccidentes[32:33]
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>informeFinal</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>32</th>
      <td>2012</td>
      <td>N618MX</td>
      <td>A318</td>
      <td>Cundinamarca</td>
      <td>Bogotá</td>
      <td>N 618MX</td>
      <td>Incidente Grave</td>
    </tr>
  </tbody>
</table>
</div>



#### INDEX = 80


```python
dfaccidentes[80:81]
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>informeFinal</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>80</th>
      <td>2016</td>
      <td>N279AV</td>
      <td>A330</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>COL-16-24-GIA</td>
      <td>Incidente Grave</td>
    </tr>
  </tbody>
</table>
</div>




```python
dfaccidentes.loc[80, 'municipio'] = 'Bogotá'
dfaccidentes[80:81]
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>informeFinal</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>80</th>
      <td>2016</td>
      <td>N279AV</td>
      <td>A330</td>
      <td>Bogotá D.C.</td>
      <td>Bogotá</td>
      <td>COL-16-24-GIA</td>
      <td>Incidente Grave</td>
    </tr>
  </tbody>
</table>
</div>



#### INDEX = 84


```python
dfaccidentes[84:85]
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>informeFinal</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>84</th>
      <td>2016</td>
      <td>HK5139</td>
      <td>B732</td>
      <td>Bogotá D.C.</td>
      <td>None</td>
      <td>COL-16-36-GIA</td>
      <td>Incidente Grave</td>
    </tr>
  </tbody>
</table>
</div>




```python
dfaccidentes.loc[84, 'municipio'] = 'Bogotá'
dfaccidentes[84:85]
```




<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>idFecha</th>
      <th>matricula</th>
      <th>TipoEquipo</th>
      <th>departamento</th>
      <th>municipio</th>
      <th>informeFinal</th>
      <th>categoria</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>84</th>
      <td>2016</td>
      <td>HK5139</td>
      <td>B732</td>
      <td>Bogotá D.C.</td>
      <td>Bogotá</td>
      <td>COL-16-36-GIA</td>
      <td>Incidente Grave</td>
    </tr>
  </tbody>
</table>
</div>



### Identificación de los index nulos en la  variable informeFinal
Utilizaremos el metodo "backfill", este rellena todos los valores NaN de Dataframe con el valor después del valor NaN en la misma columna. El método backfill se utilizara para la fila:
 - informeFinal


```python
nan_index = dfaccidentes[dfaccidentes['informeFinal'].isnull()==True].index.tolist()
nan_index 
```




    [186, 198]




```python
dfaccidentes['informeFinal']= dfaccidentes['informeFinal'].fillna(method="backfill")
```

### Verifiamos que no queden valores Nulos


```python
dfaccidentes.isnull().sum()
```




    idFecha         0
    matricula       0
    TipoEquipo      0
    departamento    0
    municipio       0
    informeFinal    0
    categoria       0
    dtype: int64



### Verificar duplicados y eliminar duplicados


```python
dfaccidentes.duplicated().sum()
```




    2



### Eliminamos los valores duplicados


```python
dfaccidentes = dfaccidentes.drop_duplicates()
dfaccidentes.duplicated().sum()
```




    0



# Análisis de la fuente de datos

A continuación se cuenta con los datos seleccionados para la integración de esta fuente. Como primera variable o columna tenemos el **idFecha** la cual hace referencia a la concatenación del año y el mes en que ocurrio el accidente, siguiente 2 columnas se refiera al **año** y **mes** anteriormente descrito. En la cuarta columna se cuenta con la **matrícula** del avion, seguida de tu **tipoEquipo** el cual determiina el tipo de aeronave que se utilizo. Por ultimo para resaltar esta el **municipio**, **departamento**, **categoria** y **numero de accidente**, las cuales nos ayudaran a definir en donde, si fue un accidente grave y la cantidad por avion.


```python
dfaccidentes.info()
```

    <class 'pandas.core.frame.DataFrame'>
    Int64Index: 199 entries, 0 to 200
    Data columns (total 7 columns):
     #   Column        Non-Null Count  Dtype 
    ---  ------        --------------  ----- 
     0   idFecha       199 non-null    int32 
     1   matricula     199 non-null    object
     2   TipoEquipo    199 non-null    object
     3   departamento  199 non-null    object
     4   municipio     199 non-null    object
     5   informeFinal  199 non-null    object
     6   categoria     199 non-null    object
    dtypes: int32(1), object(6)
    memory usage: 11.7+ KB


## Número de TipoEquipo y distribución


```python
print('Total de TipoEquipo unicas', len(dfaccidentes.TipoEquipo.unique()))
pd.DataFrame(dfaccidentes['TipoEquipo'].value_counts()).join(dfaccidentes['TipoEquipo'].value_counts(normalize=True), lsuffix='_')
```

    Total de TipoEquipo unicas 69





<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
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
      <td>0.140704</td>
    </tr>
    <tr>
      <th>PA28</th>
      <td>17</td>
      <td>0.085427</td>
    </tr>
    <tr>
      <th>C172</th>
      <td>13</td>
      <td>0.065327</td>
    </tr>
    <tr>
      <th>B206</th>
      <td>11</td>
      <td>0.055276</td>
    </tr>
    <tr>
      <th>C206</th>
      <td>10</td>
      <td>0.050251</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>PA38</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>R22</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>BE40</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>B350</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>B722</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
  </tbody>
</table>
<p>69 rows × 2 columns</p>
</div>



### Remplazo de valores de TipoEquipo que tengan dos nombres, dejando unicamente el primero


```python
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('B222/H500','B222')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('A320/JS41','A320')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('PA31/AT29','PA31')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('C188/C303','C188')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('A320/A320','A320')
dfaccidentes['TipoEquipo'] =  dfaccidentes['TipoEquipo'].str.replace('D328/JS41','D328')
```

## Número de departamento y distribución


```python
print('Total de departamentos unicos', len(dfaccidentes.departamento.unique()))
pd.DataFrame(dfaccidentes['departamento'].value_counts()).join(dfaccidentes['departamento'].value_counts(normalize=True), lsuffix='_')
```

    Total de departamentos unicos 65





<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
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
      <td>22</td>
      <td>0.110553</td>
    </tr>
    <tr>
      <th>Meta</th>
      <td>17</td>
      <td>0.085427</td>
    </tr>
    <tr>
      <th>Antioquia</th>
      <td>12</td>
      <td>0.060302</td>
    </tr>
    <tr>
      <th>Santander</th>
      <td>11</td>
      <td>0.055276</td>
    </tr>
    <tr>
      <th>Valle Del Cauca</th>
      <td>11</td>
      <td>0.055276</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>Yopal</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>Rionegro</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>Ciénaga</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>Neiva</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>Vichada</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
  </tbody>
</table>
<p>65 rows × 2 columns</p>
</div>



## Número de municipio y distribución



```python
print('Total de municipios unicos', len(dfaccidentes.municipio.unique()))
pd.DataFrame(dfaccidentes['municipio'].value_counts()).join(dfaccidentes['municipio'].value_counts(normalize=True), lsuffix='_')
```

    Total de municipios unicos 142





<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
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
      <th>Chia</th>
      <td>9</td>
      <td>0.045226</td>
    </tr>
    <tr>
      <th>Bogotá</th>
      <td>8</td>
      <td>0.040201</td>
    </tr>
    <tr>
      <th>Villavicencio</th>
      <td>6</td>
      <td>0.030151</td>
    </tr>
    <tr>
      <th>Barrancabermeja</th>
      <td>4</td>
      <td>0.020101</td>
    </tr>
    <tr>
      <th>Rionegro</th>
      <td>3</td>
      <td>0.015075</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>Huila</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>Magdalena</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>Antioquia</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>Casanare</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
    <tr>
      <th>Chaparral</th>
      <td>1</td>
      <td>0.005025</td>
    </tr>
  </tbody>
</table>
<p>142 rows × 2 columns</p>
</div>



## Número de categoria y distribución



```python
print('Total de categorias unicas', len(dfaccidentes.categoria.unique()))
pd.DataFrame(dfaccidentes['categoria'].value_counts()).join(dfaccidentes['categoria'].value_counts(normalize=True), lsuffix='_')
```

    Total de categorias unicas 2





<div>
<style scoped>
    .dataframe tbody tr th:only-of-type {
        vertical-align: middle;
    }

    .dataframe tbody tr th {
        vertical-align: top;
    }

    .dataframe thead th {
        text-align: right;
    }
</style>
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
      <td>114</td>
      <td>0.572864</td>
    </tr>
    <tr>
      <th>Incidente Grave</th>
      <td>85</td>
      <td>0.427136</td>
    </tr>
  </tbody>
</table>
</div>



### Forma de los datos Final


```python

print(f'row_number: {dfaccidentes.shape[0]} ,', f'columns_number: {dfaccidentes.shape[1]}')
```

    row_number: 199 , columns_number: 7


# Restructuración del Modelo-Diagrama Multidimensional con integración de fuente Accidentes

De manera paralela se adelantaba la definición gráfica del modelo en la aplicación GenMyModel, con el objetivo de actualizar la estructura de tablas dimensión y de hechos contenida en la iteración anterior.

Este proceso incluyó actualizar para el modelo una nueva tabla de hechos **“HechoAccidentes”** con todos los atributos útiles anteriormente perfilados y analizados.

Las nuevas asociaciones para la tabla de hechos **“HechoAccidentes”** consiste en relacionar el atributo  **“idEquipo”** con su homónimo en la dimensión **“Equipo”**. 
