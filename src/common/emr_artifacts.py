"""Commit IRA artifacts in HDFS and publish verified files to the run's S3 prefix."""

from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from src.common.logger import get_logger

logger = get_logger(__name__)


class EmrRunArtifacts:
    def __init__(self, spark, config):
        import boto3

        self.spark = spark
        self.bucket = config.s3_bucket
        self.run_prefix = config.object_key(f"runs/{config.run_id}/")
        self.s3 = boto3.client("s3", region_name=config.aws_region)
        jvm = spark.sparkContext._jvm
        self.path = jvm.org.apache.hadoop.fs.Path
        self.hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        self.fs = jvm.org.apache.hadoop.fs.FileSystem.get(self.hadoop_conf)
        if self.fs.getUri().getScheme() != "hdfs":
            raise RuntimeError(f"El modo IRA requiere HDFS distribuido. fs.defaultFS={self.fs.getUri()}")
        self.permission = jvm.org.apache.hadoop.fs.permission.FsPermission
        self.stage = self.path(self.fs.getHomeDirectory(), f".ira-evento-{config.run_id}")

    def __enter__(self):
        if self._s3_files(self.run_prefix) or self.fs.exists(self.stage):
            raise RuntimeError(f"Ya hay artefactos para {self.run_prefix}. Reintenta con otro run_id.")
        if not self.fs.mkdirs(self.stage, self.permission("700")):
            raise RuntimeError(f"No se pudo crear el staging HDFS: {self.stage}")
        logger.info("Staging HDFS=%s y destino S3=s3://%s/%s", self.stage, self.bucket, self.run_prefix)
        return self

    def __exit__(self, *_):
        try:
            if not self.fs.delete(self.stage, True):
                logger.warning("No se retiró el staging HDFS de la corrida: %s", self.stage)
        except Exception:
            logger.warning("No se pudo retirar el staging HDFS de la corrida: %s", self.stage, exc_info=True)

    def _s3_files(self, prefix):
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return {
            item["Key"]: item["Size"]
            for page in pages
            for item in page.get("Contents", ())
        }

    def _paths(self, destination):
        url = urlsplit(destination)
        prefix = url.path.lstrip("/").rstrip("/") + "/"
        if url.scheme != "s3" or url.netloc != self.bucket or not prefix.startswith(self.run_prefix):
            raise ValueError(f"Destino fuera de la corrida IRA: {destination}")
        staged = self.path(self.stage, prefix[len(self.run_prefix):].rstrip("/"))
        return staged, prefix

    def _publish(self, staged, prefix, *, model=False):
        if not self.fs.exists(staged):
            raise RuntimeError(f"Spark no creó el destino HDFS: {staged}")
        if not model and not self.fs.exists(self.path(staged, "_SUCCESS")):
            raise RuntimeError(f"El commit Parquet no dejó el marcador _SUCCESS en {staged}.")
        files = {}
        listing = self.fs.listFiles(staged, True)
        root = staged.toUri().getPath().rstrip("/") + "/"
        while listing.hasNext():
            item = listing.next()
            uri = item.getPath()
            name = uri.toUri().getPath()[len(root):]
            if name == "_SUCCESS" or name.endswith("/_SUCCESS"):
                continue
            if any(part.startswith(("_", ".")) for part in name.split("/")):
                raise RuntimeError(f"Hay objetos temporales tras el commit HDFS: {uri}")
            if item.getLen() <= 0 or item.getLen() > 5 * 1024**3:
                raise RuntimeError(f"Tamaño fuera del rango de publicación IRA: {uri} ({item.getLen()} bytes)")
            files[name] = (uri, item.getLen())

        parquet_count = sum(name.endswith(".parquet") for name in files)
        has_metadata = any(name.startswith("metadata/part-") for name in files)
        if not parquet_count or (model and not has_metadata) or (not model and parquet_count != len(files)):
            raise RuntimeError(f"Commit HDFS incompleto en {staged}: {len(files)} archivos, {parquet_count} Parquet.")

        with TemporaryDirectory(prefix="ira-commit-") as scratch:
            local = Path(scratch) / "part"
            for name, (uri, size) in files.items():
                self.fs.copyToLocalFile(False, uri, self.path(local.as_uri()), True)
                if local.stat().st_size != size:
                    raise RuntimeError(f"La copia local de {uri} no conserva los {size} bytes del commit.")
                with local.open("rb") as stream:
                    self.s3.put_object(
                        Bucket=self.bucket, Key=f"{prefix}{name}", Body=stream,
                        ContentLength=size, IfNoneMatch="*",
                    )
                local.unlink()

        expected = {f"{prefix}{name}": size for name, (_, size) in files.items()}
        actual = self._s3_files(prefix)
        if actual != expected:
            raise RuntimeError(
                f"Inventario S3 diferente al commit HDFS en s3://{self.bucket}/{prefix}. "
                f"Esperados={len(expected)}, visibles={len(actual)}. "
                f"Faltan o difieren={sorted(key for key in expected if actual.get(key) != expected[key])[:5]}."
            )
        logger.info("S3 verificado: s3://%s/%s archivos=%d parquet=%d bytes=%d",
                    self.bucket, prefix, len(actual), parquet_count, sum(actual.values()))
        return actual

    def parquet(self, frame, destination):
        from pyspark.errors import AnalysisException

        expected = frame.count()
        if not expected:
            raise RuntimeError(f"Se rechazó una escritura vacía en {destination}.")
        staged, prefix = self._paths(destination)
        frame.write.parquet(staged.toString())
        files = self._publish(staged, prefix)
        try:
            frame_on_s3 = self.spark.read.parquet(destination)
        except AnalysisException as exc:
            raise RuntimeError(f"Spark no pudo abrir {destination} aunque S3 lista "
                               f"{len(files)} archivos Parquet del commit HDFS.") from exc
        visible = {urlsplit(uri).path.lstrip("/") for uri in frame_on_s3.inputFiles()}
        if visible != set(files):
            raise RuntimeError(f"Spark no ve el inventario S3 completo en {destination}: "
                               f"esperados={len(files)} visibles={len(visible)}.")
        if dict(frame.dtypes) != dict(frame_on_s3.dtypes):
            raise RuntimeError(f"Cambió el esquema en {destination}: "
                               f"esperado={frame.dtypes} leído={frame_on_s3.dtypes}.")
        actual = frame_on_s3.count()
        if actual != expected:
            raise RuntimeError(f"Cantidad incorrecta en {destination}: esperada={expected}, leída={actual}.")
        logger.info("Parquet reabierto: %s registros=%d esquema=%s", destination, actual, frame_on_s3.dtypes)
        return frame_on_s3

    def model(self, model, destination):
        from pyspark.ml import PipelineModel

        staged, prefix = self._paths(destination)
        model.write().save(staged.toString())
        self._publish(staged, prefix, model=True)
        loaded = PipelineModel.load(destination)
        if [stage.uid for stage in loaded.stages] != [stage.uid for stage in model.stages]:
            raise RuntimeError(f"El modelo reabierto tiene etapas distintas en {destination}.")
        return loaded
