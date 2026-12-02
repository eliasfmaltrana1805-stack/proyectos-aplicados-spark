# Proyecto 4: Análisis de Logs de un Servidor Web con Apache Spark

Autores: Elias Francisco Maltrana Luna · Alejandro Jiménez Reyes · Ricardo Alarcón Barragán · Emmanuel Hernández Alfonso

Este proyecto procesa un registro real de accesos de servidor web en formato Apache Common Log (~4.47 millones de líneas) utilizando PySpark para detectar patrones de tráfico, errores HTTP y posibles abusos.

## Objetivos y Funcionalidades Implementadas

1. **Carga y Parseo con RDDs:** Lectura directa del archivo comprimido (`access_log.gz`) y extracción de campos (`ip`, `fecha`, `metodo`, `ruta`, `protocolo`, `status`, `bytes`) mediante expresiones regulares (`re.match`), descartando registros mal formados.
2. **Estructuración en DataFrames:** Conversión del RDD limpio a un Spark DataFrame tipado (`status` y `bytes` como enteros).
3. **Top 10 Rutas con Errores (4xx / 5xx):** Agrupación por `ruta` y código de estado para identificar los endpoints con mayor tasa de fallos.
4. **Detección de IPs Sospechosas (Window Functions):** Cálculo del total de peticiones y porcentaje de errores por dirección IP, marcando como sospechosas aquellas con más de 100 peticiones y más del 50% de respuestas con error.
5. **Histograma de Tráfico por Hora:** Extracción de la hora del timestamp para analizar la distribución temporal de las peticiones.
6. **Bonus — Structured Streaming:** Procesamiento incremental mediante `readStream` sobre micro-lotes en la carpeta `ENTRADA/` con trigger de `10 seconds`.

## Ejecución

1. Descargar el dataset:
   `mkdir -p DATOS && wget "https://raw.githubusercontent.com/josepgarcia/datos/main/access_log.gz" -P ./DATOS`
2. Ejecutar las celdas secuencialmente en Jupyter Notebook o JupyterLab.

Revisado por Elias Maltrana.
