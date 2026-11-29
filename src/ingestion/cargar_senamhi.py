"""
Script de Ingesta para Datos Meteorológicos (SENAMHI).
Copia el archivo crudo a la capa Bronze particionado por fecha de carga,
verificando el hash SHA-256 en el registro de control de lotes.
"""

import argparse
from pathlib import Path
import sys
from typing import Optional
from src.common.config import AppConfig, get_config
from src.common.logger import get_logger
from src.ingestion.raw_ingestor import ingest_raw_file
from src.ingestion.batch_manager import BatchMetadata

logger = get_logger("Ingesta_SENAMHI")


def buscar_archivo_candidato(config: Optional[AppConfig] = None) -> Optional[str]:
    """Busca archivos CSV candidatos disponibles en el repositorio para SENAMHI."""
    cfg = config or get_config()
    rutas_candidatas = [
        cfg.root_dir / "data" / "raw" / "senamhi" / "dataset_SENAMHI.csv",
        cfg.root_dir / "data" / "raw" / "senamhi" / "Clima_LaLibertad_2015_2024_Completo.csv",
        cfg.root_dir / "data" / "processed" / "senamhi" / "Clima_La_Libertad_2015_2024.csv",
    ]
    for ruta in rutas_candidatas:
        if ruta.is_file():
            return str(ruta)
    candidatos = sorted((cfg.root_dir / "data" / "raw" / "senamhi").glob("*.csv"))
    if not candidatos:
        candidatos = sorted((cfg.root_dir / "data" / "processed" / "senamhi").glob("*.csv"))
    if len(candidatos) == 1:
        return str(candidatos[0])
    if len(candidatos) > 1:
        raise ValueError("Hay varios CSV de SENAMHI; indique uno con --archivo.")
    return None


def cargar_senamhi(archivo_origen: Optional[str] = None, force: bool = False, *, config: Optional[AppConfig] = None) -> Optional[BatchMetadata]:
    """
    Ejecuta el proceso de ingesta del lote de SENAMHI a la capa Bronze.

    Args:
        archivo_origen: Ruta al archivo CSV a cargar. Si es None, busca candidato local.
        force: Si es True, fuerza la ingesta aunque el hash ya haya sido procesado.

    Returns:
        Optional[BatchMetadata]: Metadatos del lote si fue ingerido, None si fue omitido o falló.
    """
    cfg = config or get_config()
    ruta_archivo = archivo_origen or buscar_archivo_candidato(cfg)
    if not ruta_archivo:
        if cfg.is_aws:
            raise FileNotFoundError("Falta el CSV de senamhi para la ingesta AWS.")
        logger.error("No se encontró ningún archivo CSV de SENAMHI para ingerir.")
        return None

    logger.info("Iniciando ingesta de SENAMHI desde: %s (force=%s)", ruta_archivo, force)
    exito, metadata, estado = ingest_raw_file(
        file_path=ruta_archivo,
        source="senamhi",
        force=force,
        config=cfg,
    )

    if exito and metadata:
        logger.info("Ingesta de SENAMHI finalizada exitosamente. Lote: %s", metadata.batch_id)
        return metadata
    elif estado == "SKIPPED_DUPLICATE":
        logger.info("Lote de SENAMHI ya existente (duplicado). Proceso omitido sin error.")
        return None
    else:
        logger.error("Error al ingerir archivo de SENAMHI: %s", estado)
        return None


def main():
    parser = argparse.ArgumentParser(description="Ingesta de datos crudos de SENAMHI a la capa Bronze.")
    parser.add_argument("--archivo", type=str, default=None, help="Ruta al archivo CSV de entrada.")
    parser.add_argument("--force", action="store_true", help="Forzar la recarga ignorando el hash SHA-256.")
    args = parser.parse_args()

    meta = cargar_senamhi(archivo_origen=args.archivo, force=args.force)
    sys.exit(0 if meta or not args.force else 1)


if __name__ == "__main__":
    main()
