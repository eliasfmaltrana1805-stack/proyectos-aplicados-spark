from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "ProyectosAplicadosSpark") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )


if __name__ == "__main__":
    spark = get_spark_session()
    print("SparkSession initialized:", spark.version)
    spark.stop()