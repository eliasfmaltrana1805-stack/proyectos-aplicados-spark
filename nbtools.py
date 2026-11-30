"""Utilidades comunes para generar los notebooks de Proyectos Aplicados."""
import textwrap
import nbformat as nbf

KERNEL = {"name": "rdd-env", "display_name": "rdd-env", "language": "python"}


def md(s):
    return nbf.v4.new_markdown_cell(textwrap.dedent(s).strip("\n"))


def code(s):
    return nbf.v4.new_code_cell(textwrap.dedent(s).strip("\n"))


def save(path, cells):
    nb = nbf.v4.new_notebook()
    nb.metadata["kernelspec"] = KERNEL
    nb.cells = cells
    nbf.write(nb, path)


def spark_cell(app, cores=8, shuffle=16, mem="4g"):
    return code(f'''
    from pyspark.sql import SparkSession
    import pyspark.sql.functions as F
    from pyspark.sql import Window

    spark = (SparkSession.builder
             .appName("{app}")
             .master("local[{cores}]")
             .config("spark.driver.memory", "{mem}")
             .config("spark.sql.shuffle.partitions", "{shuffle}")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext
    print("Spark", spark.version, "| cores:", sc.defaultParallelism)
    ''')
