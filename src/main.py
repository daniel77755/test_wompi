import polars as pl
import logging
from pathlib import Path

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

def find_jsonl_file(folder: Path) -> Path | None:
    """
    Busca un archivo JSONL en la carpeta especificada.
    
    Args:
        folder: Ruta de la carpeta donde buscar
        
    Returns:
        Path del archivo encontrado o None si no existe
    """
    jsonl_file = next(folder.glob("*.jsonl"), None)
    
    if not jsonl_file:
        logging.warning(f"No se encontró archivo .jsonl en {folder}")
        return None
    
    logging.info(f"Archivo encontrado: {jsonl_file.name}")
    return jsonl_file


def extract_data(file_path: Path) -> pl.DataFrame:
    """
    Carga un archivo JSONL en un DataFrame de Polars.
    
    Args:
        file_path: Ruta del archivo JSONL
        
    Returns:
        DataFrame con los datos cargados
    """
    logging.info(f"Leyendo archivo: {file_path.name}")
    df = pl.read_ndjson(file_path)
    
    logging.info(f"Archivo cargado exitosamente")
    logging.info(f"Dimensiones: {df.shape[0]} filas x {df.shape[1]} columnas")
    logging.info(f"Columnas: {df.columns}")
    
    return df


def transform_data(df: pl.DataFrame) -> pl.DataFrame:
    """
    Transforma los datos: filtra aprobados, extrae campos y agrega.
    
    Args:
        df: DataFrame con datos crudos
        
    Returns:
        DataFrame agregado con BIN, día, cantidad y monto total
    """
    logging.info("Iniciando transformación de datos...")
    
    df_transformed = (
        df.filter(pl.col("status") == "APPROVED")
        .with_columns([
            pl.col("payment_method_type").struct.field("extra").struct.field("bin").alias("BIN"),
            pl.col("created_at").str.to_datetime().dt.date().alias("dia_transaccion"),
            pl.col("amount_in_cents").alias("monto_cent")
        ])
        .group_by(["BIN", "dia_transaccion"])
        .agg([
            pl.len().alias("cantidad_transacciones"),
            pl.sum("monto_cent").alias("monto_total_aprobado_cent")
        ])
        .sort(["dia_transaccion", "BIN"])
    )
    
    logging.info(f"Transformación completada: {df_transformed.shape[0]} registros agregados")
    return df_transformed


def save_data(df: pl.DataFrame, output_path: str | Path) -> None:
    """
    Guarda el DataFrame en formato Parquet.
    
    Args:
        df: DataFrame a guardar
        output_path: Ruta donde guardar el archivo
    """
    df.write_parquet(output_path)
    logging.info(f"Datos guardados en: {output_path}")


def main(folder_path: str) -> None:
    """
    Pipeline ETL principal para procesar archivos JSONL.
    
    Args:
        folder_path: Ruta de la carpeta con el archivo JSONL
    """
    try:
        # Extract: Buscar y cargar archivo
        folder = Path(folder_path)
        jsonl_file = find_jsonl_file(folder)
        
        if not jsonl_file:
            return
        
        df_raw = extract_data(jsonl_file)
        
        # Transform: Procesar y agregar datos
        df_processed = transform_data(df_raw)
        
        # Load: Guardar resultado
        output_file = "src/vista_agregada.parquet"
        logging.info(f"Vista agregada {df_processed.shape[0]} filas x {df_processed.shape[1]} columnas")
        save_data(df_processed, output_file)
        
        logging.info("Pipeline ETL completado exitosamente")
        
        
    except FileNotFoundError as e:
        logging.error(f"Error: No se encontró el archivo o carpeta especificada - {e}")
    except pl.exceptions.ComputeError as e:
        logging.error(f"Error al procesar datos con Polars: {e}")


if __name__ == "__main__":
    main("transactions_50k")
