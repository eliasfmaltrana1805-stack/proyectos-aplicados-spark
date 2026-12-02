from nbtools import md, code, save, spark_cell

cells = []
cells.append(md('''
# Proyecto 4: Logs de un Servidor Web
**Parseo con RDDs + regex, DataFrames, agregaciones, Window Functions y (bonus) Structured Streaming**

Autores: Elias Francisco Maltrana Luna · Alejandro Jiménez Reyes · Ricardo Alarcón Barragán · Emmanuel Hernández Alfonso · Dataset: `access_log.gz` — 4.477.843 líneas en Apache Common Log Format (`github.com/josepgarcia/datos`)

**Objetivos de aprendizaje**
- Parseo de texto no estructurado con RDDs y expresiones regulares.
- Transformar RDDs en DataFrames estructurados.
- Agregaciones y Window Functions sobre datos de logs.
- (Bonus) Adaptar el análisis a Structured Streaming.
'''))

cells.append(md('## 1. Descarga del dataset'))
cells.append(code('''
!mkdir -p DATOS
!wget -nc -q "https://raw.githubusercontent.com/josepgarcia/datos/main/access_log.gz" -P ./DATOS
!ls -la ./DATOS
!zcat ./DATOS/access_log.gz | head -3
'''))
cells.append(md('''
Formato: `IP - - [fecha:hora zona] "MÉTODO ruta PROTOCOLO" código_estado bytes`. Son **más de 4,4 millones de líneas**:
mientras desarrollamos trabajamos con una muestra pequeña y solo corremos el fichero completo al final.
'''))

cells.append(md('## 2. Sesión de Spark'))
cells.append(spark_cell("P4 Logs Servidor Web", shuffle=16, mem="6g"))

cells.append(md('''
## 3. Paso 1 — Parseo con regex y conversión a DataFrame
### 3.1 La expresión regular
Probamos el patrón contra varias líneas de ejemplo **antes** de lanzarlo contra el fichero entero, incluyendo líneas mal formadas.
'''))
cells.append(code('''
import re
patron = r'(\\S+) - - \\[(.*?)\\] "(\\S+) (\\S+) (\\S+)" (\\d+) (\\S+)'

pruebas = [
    '10.223.157.186 - - [15/Jul/2009:14:58:59 -0700] "GET / HTTP/1.1" 403 202',
    '10.223.157.186 - - [15/Jul/2009:14:58:59 -0700] "GET /favicon.ico HTTP/1.1" 404 209',
    '10.1.2.3 - - [16/Jul/2009:01:02:03 -0700] "POST /login HTTP/1.1" 500 -',     # bytes = '-'
    'esto no es una linea de log',                                                    # basura
    '10.1.2.3 - - [16/Jul/2009:01:02:03 -0700] "-" 408 -',                            # petición vacía/malformada
]
for p in pruebas:
    m = re.match(patron, p)
    print("OK " if m else "NO ", p[:75], "->", m.groups() if m else None)
'''))

cells.append(md('''
### 3.2 Función de parseo y primera prueba con una **muestra**
`parsea()` devuelve `None` si la línea no hace match (se descarta después); `status` y `bytes` se convierten a entero
(`bytes = '-'` significa «sin cuerpo», lo guardamos como 0).
'''))
cells.append(code('''
patron_c = re.compile(patron)

def parsea(linea):
    m = patron_c.match(linea)
    if m is None:
        return None
    ip, fecha, metodo, ruta, protocolo, status, nbytes = m.groups()
    return (ip, fecha, metodo, ruta, protocolo, int(status), 0 if nbytes == "-" else int(nbytes))

from pyspark.sql.types import StructType, StructField, StringType, IntegerType
ESQUEMA = StructType([
    StructField("ip", StringType()), StructField("fecha", StringType()), StructField("metodo", StringType()),
    StructField("ruta", StringType()), StructField("protocolo", StringType()),
    StructField("status", IntegerType()), StructField("bytes", IntegerType()),
])

lineas_total = sc.textFile("./DATOS/access_log.gz")
print("Particiones del .gz (un gzip no es divisible):", lineas_total.getNumPartitions())

# --- MUESTRA (1 %) ---
muestra = lineas_total.sample(False, 0.01, seed=42)
parsed_m = muestra.map(parsea)
n_m, ok_m = parsed_m.count(), parsed_m.filter(lambda x: x is not None).count()
print(f"Muestra: {n_m:,} líneas, {ok_m:,} parseadas, {n_m-ok_m:,} descartadas ({(n_m-ok_m)/n_m:.3%})")

df_m = spark.createDataFrame(parsed_m.filter(lambda x: x is not None), ESQUEMA)   # esquema explícito: sin inferencia
df_m.show(5, truncate=False)
df_m.printSchema()
'''))

cells.append(md('''
### 3.3 Fichero completo
Un `.gz` no se puede dividir, así que Spark lo lee en **1 partición**; hacemos `repartition(16)` justo después para
paralelizar el parseo con regex en todos los cores. Guardamos en caché el RDD ya parseado para no repetir el trabajo.
'''))
cells.append(code('''
import time
t0 = time.time()
parsed_raw = lineas_total.repartition(16).map(parsea).cache()

n_total = parsed_raw.count()                                      # primera acción: lee, parsea y cachea
parsed_ok = parsed_raw.filter(lambda x: x is not None)
n_ok = parsed_ok.count()
print(f"Líneas totales   : {n_total:,}")
print(f"Líneas parseadas : {n_ok:,}")
print(f"Líneas descartadas (sin match): {n_total - n_ok:,}  ({(n_total - n_ok)/n_total:.4%})")
print(f"Tiempo: {time.time()-t0:.0f} s")
'''))
cells.append(code('''
logs = spark.createDataFrame(parsed_ok, ESQUEMA)
# Hora del día tal y como figura en el log (hora local del servidor, sin convertir de zona) + grupo de status
logs = (logs.withColumn("hora", F.regexp_extract("fecha", r"^[^:]+:(\\d{2}):", 1).cast("int"))
            .withColumn("es_error", (F.col("status") >= 400).cast("int"))
            .cache())
print("Filas del DataFrame:", f"{logs.count():,}")
logs.printSchema()
logs.show(5, truncate=False)
logs.groupBy("status").count().orderBy("status").show(30)
'''))

cells.append(md('''
## 4. Paso 2 — Top 10 rutas que más errores 4xx/5xx generan
Agrupamos por `ruta` y `status`, contamos y ordenamos.
'''))
cells.append(code('''
errores = logs.filter(F.col("status") >= 400)
print("Peticiones con error (4xx/5xx):", f"{errores.count():,}")

print("Top 10 por (ruta, status):")
(errores.groupBy("ruta", "status").count().orderBy(F.col("count").desc()).show(10, truncate=70))

print("Top 10 por ruta (suma de todos sus códigos de error):")
(errores.groupBy("ruta").agg(F.count("*").alias("errores"),
                             F.collect_set("status").alias("codigos"))
        .orderBy(F.col("errores").desc()).show(10, truncate=70))
'''))

cells.append(md('''
> **Observación:** en este log **no hay ningún error 5xx** (el mayor es 416); todos los errores son 4xx. El gran dominador es `/robots.txt` con 404
> (los buscadores lo piden y el sitio no lo tiene), seguido de intentos de acceso a rutas administrativas (`/database/index.php`, 401).
'''))

cells.append(md('''
## 5. Paso 3 — IPs sospechosas (Window Function)
Para cada IP: peticiones totales y % de ellas que fueron errores. **«Sospechosa»** = más de **100** peticiones **y**
más del **50 %** de errores. Con una Window Function calculamos esas métricas como columnas junto a cada fila:
`partitionBy("ip")`.
'''))
cells.append(code('''
w_ip = Window.partitionBy("ip")
con_ventana = (logs
    .withColumn("peticiones_ip", F.count("*").over(w_ip))
    .withColumn("errores_ip",    F.sum("es_error").over(w_ip))
    .withColumn("pct_errores",   F.round(F.col("errores_ip") / F.col("peticiones_ip") * 100, 2)))

ips_ventana = (con_ventana.select("ip", "peticiones_ip", "errores_ip", "pct_errores").distinct()
    .withColumn("sospechosa", (F.col("peticiones_ip") > 100) & (F.col("pct_errores") > 50)))

print("IPs distintas:", ips_ventana.count())
ips_ventana.filter("sospechosa").orderBy(F.col("peticiones_ip").desc()).show(20, truncate=False)
'''))
cells.append(code('''
# Verificación cruzada: la misma lógica con una agregación (groupBy) tiene que dar exactamente las mismas IPs
ips_agg = (logs.groupBy("ip")
           .agg(F.count("*").alias("peticiones"), F.sum("es_error").alias("errores"))
           .withColumn("pct", F.col("errores") / F.col("peticiones") * 100)
           .withColumn("sospechosa", (F.col("peticiones") > 100) & (F.col("pct") > 50)))

s_v = {r.ip for r in ips_ventana.filter("sospechosa").collect()}
s_a = {r.ip for r in ips_agg.filter("sospechosa").collect()}
print("IPs sospechosas (ventana):", len(s_v), "| (agregación):", len(s_a), "| coinciden:", s_v == s_a)

print("\\nDistribución de IPs por tramo de peticiones:")
(ips_agg.withColumn("tramo", F.when(F.col("peticiones") > 100, ">100").otherwise("<=100"))
        .groupBy("tramo", "sospechosa").count().show())
'''))

cells.append(md('''
## 6. Paso 4 — Tráfico por hora (histograma)
'''))
cells.append(code('''
trafico = logs.groupBy("hora").agg(F.count("*").alias("total_peticiones")).orderBy("hora")
trafico.show(24)

pico = trafico.orderBy(F.col("total_peticiones").desc()).first()
valle = trafico.orderBy(F.col("total_peticiones").asc()).first()
print(f"Hora con más tráfico: {pico.hora:02d}h ({pico.total_peticiones:,}) | con menos: {valle.hora:02d}h ({valle.total_peticiones:,})")

# Histograma en modo texto (cada # ≈ 0,5 % del total; la hora es la del log, zona del servidor -0700)
filas = trafico.collect(); total = sum(r.total_peticiones for r in filas)
for r in filas:
    print(f"{r.hora:02d}h | {'#' * round(r.total_peticiones / total * 200):<30} {r.total_peticiones:>9,}  ({r.total_peticiones/total:.1%})")
'''))

cells.append(md('''
## 7. Bonus — Structured Streaming sobre el log
Convertimos el Paso 1 a **streaming**: dividimos el log en ficheros de **100.000 líneas** dentro de `ENTRADA/` y leemos esa carpeta
con `readStream`, con un trigger `processingTime="10 seconds"` (igual que en el proyecto *Streaming Facturas*).

Dos diferencias respecto al batch, por restricciones de Structured Streaming:
- Un **RDD no puede ser fuente de streaming**, así que el parseo con `re.match` se sustituye por `regexp_extract` (misma regex).
- Las líneas sin match devuelven cadena vacía → las filtramos (equivalente al `None` del RDD).
'''))
cells.append(code('''
import os, gzip, shutil

LINEAS_POR_FICHERO = 100_000
shutil.rmtree("ENTRADA", ignore_errors=True); shutil.rmtree("chk_logs", ignore_errors=True)
os.makedirs("ENTRADA")

n_ficheros, buffer = 0, []
def vuelca():
    global n_ficheros, buffer
    with open(f"ENTRADA/access_log_{n_ficheros:03d}.log", "w") as f:
        f.writelines(buffer)
    n_ficheros += 1; buffer = []

with gzip.open("./DATOS/access_log.gz", "rt", errors="replace") as f:
    for linea in f:
        buffer.append(linea)
        if len(buffer) == LINEAS_POR_FICHERO:
            vuelca()
if buffer:
    vuelca()
print("Ficheros creados en ENTRADA/:", n_ficheros)
print(sorted(os.listdir("ENTRADA"))[:3], "...", sorted(os.listdir("ENTRADA"))[-1])
'''))
cells.append(code('''
RX = r'^(\\S+) - - \\[(.*?)\\] "(\\S+) (\\S+) (\\S+)" (\\d+) (\\S+)'

crudo = (spark.readStream
         .format("text")
         .option("maxFilesPerTrigger", 5)                     # 5 ficheros (500.000 líneas) por micro-batch
         .load("ENTRADA"))

stream_logs = (crudo
    .select(F.regexp_extract("value", RX, 1).alias("ip"),
            F.regexp_extract("value", RX, 2).alias("fecha"),
            F.regexp_extract("value", RX, 3).alias("metodo"),
            F.regexp_extract("value", RX, 4).alias("ruta"),
            F.regexp_extract("value", RX, 6).cast("int").alias("status"))
    .filter(F.col("ip") != "")                                # equivale a descartar los None del RDD
    .withColumn("hora", F.regexp_extract("fecha", r"^[^:]+:(\\d{2}):", 1).cast("int")))

print("¿Es un DataFrame en streaming?", stream_logs.isStreaming)
stream_logs.printSchema()
'''))
cells.append(md('''
Lanzamos **dos consultas** sobre el mismo flujo: top de rutas con error y tráfico por hora. Usamos el sink `memory` para
poder consultar el resultado con SQL desde el notebook (el sink `console` escribiría en la terminal del kernel y no se vería aquí).
Modo `complete` porque son agregaciones sin marca de agua.
'''))
cells.append(code('''
q_err = (stream_logs.filter(F.col("status") >= 400)
         .groupBy("ruta").count()
         .writeStream.outputMode("complete").format("memory").queryName("stream_top_errores")
         .trigger(processingTime="10 seconds")
         .option("checkpointLocation", "chk_logs/errores").start())

q_hora = (stream_logs.groupBy("hora").count()
          .writeStream.outputMode("complete").format("memory").queryName("stream_trafico_hora")
          .trigger(processingTime="10 seconds")
          .option("checkpointLocation", "chk_logs/hora").start())

print("Consultas activas:", [q.name for q in spark.streams.active])
'''))
cells.append(code('''
import time
# 45 ficheros de 100k líneas con 5 por micro-batch => 9 batches de ~10 s. Esperamos y vamos mostrando el avance.
t0 = time.time()
while time.time() - t0 < 150:
    time.sleep(15)
    done = spark.sql("select coalesce(sum(count),0) from stream_trafico_hora").first()[0]
    print(f"t={time.time()-t0:4.0f}s  líneas procesadas hasta ahora: {done:,}")
    if done >= n_ok and not q_hora.status["isDataAvailable"]:
        break
'''))
cells.append(code('''
print("Batches ejecutados (consulta errores):", len(q_err.recentProgress), "| última entrada de progreso:")
ult = q_err.lastProgress
print({k: ult[k] for k in ("batchId", "numInputRows", "inputRowsPerSecond", "processedRowsPerSecond", "triggerExecution") if k in ult} if ult else None)
print("Filas por batch:", [p["numInputRows"] for p in q_err.recentProgress])

print("\\nTop 10 rutas con error (streaming):")
spark.sql("select ruta, count from stream_top_errores order by count desc limit 10").show(truncate=70)
print("Tráfico por hora (streaming):")
spark.sql("select hora, count as total_peticiones from stream_trafico_hora order by hora").show(24)
'''))
cells.append(code('''
# Validación: el resultado en streaming debe coincidir EXACTAMENTE con el batch
b_err = {(r.ruta): r.errores for r in errores.groupBy("ruta").agg(F.count("*").alias("errores")).collect()}
s_err = {r.ruta: r["count"] for r in spark.sql("select ruta, count from stream_top_errores").collect()}
b_hora = {r.hora: r.total_peticiones for r in trafico.collect()}
s_hora = {r.hora: r["count"] for r in spark.sql("select hora, count from stream_trafico_hora").collect()}
print("Errores por ruta  streaming == batch:", b_err == s_err, f"({len(s_err)} rutas)")
print("Tráfico por hora  streaming == batch:", b_hora == s_hora)
print("Líneas procesadas en streaming:", f"{sum(s_hora.values()):,}", "| parseadas en batch:", f"{n_ok:,}")
'''))
cells.append(code('''
for q in spark.streams.active:
    q.stop()
print("Consultas activas tras parar:", len(spark.streams.active))
'''))

cells.append(md('''
## 8. Evaluación (rúbrica del enunciado)
| Criterio | Peso | Dónde se cumple |
|---|---|---|
| Parseo con regex | 30 % | Sección 3: regex probada, líneas sin match descartadas y contabilizadas. |
| Top errores | 20 % | Sección 4: agrupación por ruta/status con `count` y orden descendente. |
| Detección de IPs | 25 % | Sección 5: Window Function + comprobación cruzada con `groupBy`. |
| Tráfico por hora | 15 % | Sección 6: hora extraída del timestamp, tabla e histograma. |
| Streaming (bonus) | 10 % | Sección 7: `readStream` con trigger de 10 s, validado contra el batch. |

## 9. Autoevaluación
- **¿Probé mi regex contra varias líneas de ejemplo antes del fichero completo?** Sí, en la sección 3.1 (líneas buenas,
  con `-` en bytes, basura y petición malformada).
- **¿Cuántas líneas se descartaron por no hacer match?** Ver sección 3.3: porcentaje bajo.
- **¿Hasta qué punto trabajé con una muestra antes de lanzar el job completo?** Sección 3.2: muestra del 1 % con
  `sample(False, 0.01)` para validar el parseo; solo después el fichero completo.
'''))
cells.append(code('spark.stop()'))

save("P4_Logs_Servidor_Web/P4_Logs_Servidor_Web.ipynb", cells)
print("ok")
