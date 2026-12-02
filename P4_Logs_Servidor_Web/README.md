# Proyecto 4: Logs de un Servidor Web

Autores: Elias Francisco Maltrana Luna · Alejandro Jiménez Reyes · Ricardo Alarcón Barragán · Emmanuel Hernández Alfonso

Procesado de un log real Apache (4.477.843 líneas): errores, IPs sospechosas y tráfico por hora, con el bonus en Structured Streaming.

## Técnicas de Spark
- Parseo con **regex en RDD** (`re.match`), descarte de líneas mal formadas, desarrollo con **muestra del 1 %** y después fichero completo.
- `createDataFrame` con esquema explícito; `repartition(16)` porque un `.gz` no es divisible (1 sola partición).
- **Window Function** `partitionBy("ip")` para peticiones y % de errores por IP, validada contra un `groupBy`.
- **Structured Streaming**: 45 ficheros de 100.000 líneas en `ENTRADA/`, `readStream` con `maxFilesPerTrigger=5` y `trigger(processingTime="10 seconds")`,
  `regexp_extract` en lugar del RDD, sink `memory`. El resultado se **valida contra el batch** (idéntico).

## Resultados clave
- 4.453.375 líneas parseadas; **24.468 descartadas (0,546 %)**.
- 84.888 peticiones con error (todas 4xx; no hay ningún 5xx). Top: `/robots.txt` 404 (51.975), `/database/index.php` 401 (1.500).
- **62 IPs sospechosas** (> 100 peticiones y > 50 % de errores) de 333.917 IPs.
- Hora con más tráfico: **08h (324.449)**; con menos: 22h (81.169).

## Cómo ejecutarlo
```bash
# Entorno usado: Python 3.11, PySpark 4.3.0, Java 17 (kernel de Jupyter «rdd-env»)
jupyter lab P4_Logs_Servidor_Web.ipynb      # Kernel -> rdd-env, y «Run All»
```
Las celdas `!wget` descargan el dataset a `DATOS/` (la carpeta está en `.gitignore`, no se sube). El bonus crea `ENTRADA/` (≈ 4,5 M de líneas en 45 ficheros) y `chk_logs/`; se pueden borrar al terminar. Necesita ~6 GB de RAM.

## Contenido de la carpeta
| Fichero | Descripción |
|---|---|
| `P4_Logs_Servidor_Web.ipynb` | Notebook ejecutado (con todas las salidas) |
| `P4_Logs_Servidor_Web.pdf` | Notebook exportado a PDF para Classroom |
| `README.md` | Este documento |
| `.gitignore` | Excluye `DATOS/` y temporales |
