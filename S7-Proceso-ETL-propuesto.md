## Proceso ETL
Teniendo en cuenta el modelo multidimensional propuesto, se llevó a cabo la implementación del proceso ETL. A continuación se encuentran el detalle de los pasos realizados para su desarrollo:

### Creación Tabla Hechos Accidentes


```python
equipo = spark.read.load("./Datos_semana_6/Equipo.csv", format = "csv", sep = ",", inferSchema = "true", header = "true", encoding= 'UTF-8')
```

### Tabla - Dimensión Tipo de Equipo Actualizada

### Tabla Tipo de Equipo Anterior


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



### Tabla Tipo de Equipo Nueva y Concatenación de Datos Anteriores


```python
Equipo = dfaccidentes[['TipoEquipo']]
lista = Equipo['TipoEquipo'].unique().tolist()
Equipo = pd.DataFrame(lista, columns=['TipoEquipo'])
Equipo.columns = ['tipoEquipo']
Equipo = pd.concat([dfequipo, Equipo], axis=0)

```

### Dimensión Tipo de Equipo


```python
lista = Equipo['tipoEquipo'].unique().tolist()
Equipo = pd.DataFrame(lista, columns=['tipoEquipo'])
Equipo['idEquipo'] = Equipo.index
Equipo.columns = ['tipoEquipo','idEquipo']
Equipo = Equipo[['tipoEquipo','idEquipo']]
Equipo
```




<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>tipoEquipo</th>
      <th>idEquipo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>B737</td>
      <td>0</td>
    </tr>
    <tr>
      <th>1</th>
      <td>DH8D</td>
      <td>1</td>
    </tr>
    <tr>
      <th>2</th>
      <td>F10</td>
      <td>2</td>
    </tr>
    <tr>
      <th>3</th>
      <td>F50</td>
      <td>3</td>
    </tr>
    <tr>
      <th>4</th>
      <td>JS41</td>
      <td>4</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>137</th>
      <td>M20J</td>
      <td>137</td>
    </tr>
    <tr>
      <th>138</th>
      <td>BE60</td>
      <td>138</td>
    </tr>
    <tr>
      <th>139</th>
      <td>AEST</td>
      <td>139</td>
    </tr>
    <tr>
      <th>140</th>
      <td>B06</td>
      <td>140</td>
    </tr>
    <tr>
      <th>141</th>
      <td>RJ85</td>
      <td>141</td>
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

### Tabla de Hechos Accidentes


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