A continuacion se presenta el modelo de arquitectura realizado durante el proyecto:

![Modelo Arquitectura](https://github.com/majobaqueroj26/Recursos/blob/main/WhatsApp%20Image%202021-12-05%20at%209.48.17%20PM.jpeg "Diagrama Modelo Arquitectura")

De el anterior modelo se puede observar que las fuentes de datos principales fueron los archivos .csv proporcionados por Infraestructura Visible tales como aeropuerto y vuelos. Ya en esta última etapa se incluye la fuente de datos externa de Accidentes que se obtuvo de la Aeronáutica Civil, convirtiéndose estas tres fuentes en el cor para los análisis realizados durante el proceso.

Estas fuentes iniciales pasan a una segunda capa denominada Staging, area temporal donde se realiza el proceso ETL (Extracción, Transformación y Carga de los datos) para luego ser almacenada como una base de datos relacional, basada en tablas con filas y columnas. En este repositorio es un acumulado de la información histórica y es lo que se denomina como bodega de datos. Una cuarta capa comprende el almacenamiento del cubo OLAP el cual permite tomar subconjuntos de datos y almacenarlos en otra estructura para mayor eficiencia a la hora de realizar consultas. Por último, la capa final comprende la visualización de los datos a través de herramientas como Power Bi y análisis OLAP donde el cliente final interactuar con los diferentes aplicaciones para realizar análisis que agreguen valor a la empresa como es el caso del tablero desarrollado presentado posteriormente el video de presentación a la junta directiva. 





