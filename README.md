# Proyecto 4: Logs de un Servidor Web (Spark)

Autor: Elias Francisco Maltrana Luna · Proyecto del módulo *Proyectos Aplicados* (RDD, DataFrames, Window Functions, Structured Streaming) · Dataset: `access_log.gz` de `github.com/josepgarcia/datos`

Procesa un log real de accesos Apache (4.477.843 líneas): errores, IPs sospechosas y tráfico por hora, con el bonus en Structured Streaming.

| Archivo | Contenido |
|---|---|
| `P4_Logs_Servidor_Web/P4_Logs_Servidor_Web.ipynb` | Notebook ejecutado, con todas las salidas |
| `P4_Logs_Servidor_Web/P4_Logs_Servidor_Web.pdf` | Exportación a PDF para Classroom |
| `P4_Logs_Servidor_Web/README.md` | Técnicas, resultados y cómo ejecutarlo |
| `build_p4.py`, `nbtools.py` | Generan el notebook (regenerar borra las salidas guardadas) |
| `run_nb.sh`, `export_pdf.py` | Ejecutan el notebook y lo exportan a PDF (nbconvert → HTML → Chrome headless, sin LaTeX) |

## Entorno
Python 3.11 · PySpark 4.3.0 · Java 17 · kernel de Jupyter `rdd-env` · ~6 GB de RAM. El notebook descarga el dataset con `wget` a `DATOS/` (no se sube al repo).

## Resultados clave
- 4.453.375 líneas parseadas; 24.468 descartadas (0,546 %).
- 84.888 peticiones con error, todas 4xx. Top: `/robots.txt` 404 (51.975).
- 62 IPs sospechosas (> 100 peticiones y > 50 % de errores) de 333.917.
- Hora con más tráfico: 08h (324.449). El streaming da exactamente el mismo resultado que el batch.
