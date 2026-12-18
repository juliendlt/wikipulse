"""Session Spark locale avec Delta, et l'accès `s3a://` au stockage objet si besoin."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from ..config.settings import CONFIG_DIR

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from ..storage import S3

LOG4J2_CONFIG = CONFIG_DIR / "log4j2-spark.properties"


def build_spark(app_name: str, s3: S3 | None = None) -> SparkSession:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Le driver écoute sur la boucle locale plutôt que sur l'adresse du nom de
        # machine, qui peut être celle d'un VPN ou d'une carte réseau d'entreprise.
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Les petites tables du projet n'ont pas besoin de 200 partitions de shuffle.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        # Les `cast` du silver sont stricts : une valeur invalide fait échouer l'étape.
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.executor.heartbeatInterval", "30s")
        .config("spark.driver.extraJavaOptions", f"-Dlog4j2.configurationFile={LOG4J2_CONFIG.as_uri()}")
    )
    packages = []
    if s3 is not None:
        # Les clés viennent des variables d'environnement AWS_ACCESS_KEY_ID et
        # AWS_SECRET_ACCESS_KEY, lues par la chaîne d'authentification de S3A.
        packages.append(f"org.apache.hadoop:hadoop-aws:{_hadoop_version()}")
        builder = builder.config("spark.hadoop.fs.s3a.endpoint.region", s3.region)
        if s3.endpoint:
            builder = builder.config("spark.hadoop.fs.s3a.endpoint", s3.endpoint).config("spark.hadoop.fs.s3a.path.style.access", "true")
    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()


def _hadoop_version() -> str:
    """Version de Hadoop livrée avec PySpark : hadoop-aws doit être la même."""
    import pyspark

    jars = Path(pyspark.__file__).parent / "jars"
    api = next(jars.glob("hadoop-client-api-*.jar"))
    return api.stem.removeprefix("hadoop-client-api-")
