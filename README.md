# Pipeline ETL - Agregación de Transacciones

Pipeline ETL desarrollado en Python para procesar transacciones financieras en formato JSONL y generar vistas agregadas por BIN y fecha.

## Descripción General

Este pipeline implementa un flujo ETL completo que:

1. **Extrae** datos de archivos JSONL con transacciones de pagos
2. **Transforma** los datos aplicando filtros y agregaciones
3. **Carga** el resultado en formato Parquet para análisis posterior

### Output del Pipeline

Vista agregada con las siguientes dimensiones y métricas:

| Campo | Tipo | Descripción |
|-------|------|-------------|
| `BIN` | String | Identificador bancario|
| `dia_transaccion` | Date | Fecha de la transacción (fecha creación)|
| `cantidad_transacciones` | Integer | Número de transacciones aprobadas |
| `monto_total_aprobado_cent` | Integer | Suma de montos en centavos |

## Tecnologías

- **Python 3.10+**
- **Polars**: Procesamiento eficiente de DataFrames
- **Logging**: Trazabilidad del proceso ETL

## Instalación

### 1. Crear entorno virtual (recomendado)

```bash
python -m venv venv
source venv/bin/activate  # Linux/Mac
venv\Scripts\activate     # Windows
```

### 2. Instalar dependencias

```bash
pip install -r requirements.txt
```

## Estructura del Proyecto

```
proyecto/
│
├── src
│   └── main.py                      # Script principal del pipeline
│   └── vista_agregada.parquet        # Salida del pipeline (generado)
│   └── requirements.txt              # Dependencias del proyecto
├── transactions_50k/                # Carpeta de entrada
│   └── transactions.jsonl           # Archivo JSONL con transacciones
└── README.md                        # Documentación de todo el proyecto (este archivo)
```

## Configuración

**Campos requeridos:**
- `id`: Identificador único de la transacción
- `created_at`: Timestamp de creación
- `status`: Estado de la transacción (se filtra por "APPROVED")
- `payment_method_type.extra.bin`: BIN de la tarjeta (campo anidado)
- `amount_in_cents`: Monto en centavos

## Ejecución

### Ejecución básica

```bash
python src/main.py
```

Por defecto, el script busca archivos JSONL en la carpeta `transactions_50k/`.

### Cambiar carpeta de entrada

Modificar el parámetro en `main.py`:

```python
if __name__ == "__main__":
    main("ruta/a/tu/carpeta") 
```

## Flujo del Pipeline

### 1. Extract (Extracción)

```python
def extract_data(file_path: Path) -> pl.DataFrame
```

- Busca archivo `.jsonl` en la carpeta especificada
- Lee el archivo usando `pl.read_ndjson()`
- Registra dimensiones y columnas del dataset

### 2. Transform (Transformación)

```python
def transform_data(df: pl.DataFrame) -> pl.DataFrame
```

**Operaciones aplicadas:**

1. **Filtrado**: Solo transacciones con `status == "APPROVED"`
2. **Extracción de campos anidados**: 
   - BIN desde `payment_method_type.extra.bin`
   - Fecha desde `created_at`
3. **Agregación**: Group by `[BIN, dia_transaccion]`
   - `cantidad_transacciones`: COUNT(*)
   - `monto_total_aprobado_cent`: SUM(amount_in_cents)
4. **Ordenamiento**: Por fecha y BIN

### 3. Load (Carga)

```python
def save_data(df: pl.DataFrame, output_path: Path) -> None
```

- Guarda el resultado en formato Parquet
- Archivo de salida: `vista_agregada.parquet`

## Logs del Pipeline

El pipeline genera logs informativos durante la ejecución:

```
2024-12-08 10:15:23,091 - INFO - Archivo encontrado: transactions.jsonl
2024-12-08 10:15:23,145 - INFO - Leyendo archivo: transactions.jsonl
2024-12-08 10:15:24,232 - INFO - Archivo cargado exitosamente
2024-12-08 10:15:24,233 - INFO - Dimensiones: 50000 filas x 6 columnas
2024-12-08 10:15:24,234 - INFO - Columnas: ['id', 'created_at', 'updated_at', 'status', 'payment_method_type', 'amount_in_cents']
2024-12-08 10:15:24,235 - INFO - Iniciando transformación de datos...
2024-12-08 10:15:24,456 - INFO - Transformación completada: 1247 registros agregados
2024-12-08 10:15:24,457 - INFO - Vista agregada 1247 filas x 4 columnas
2024-12-08 10:15:24,512 - INFO - Datos guardados en: vista_agregada.parquet
2024-12-08 10:15:24,513 - INFO - Pipeline ETL completado exitosamente
```

## Manejo de Errores

El pipeline maneja los siguientes errores:

| Excepción | Descripción | Solución |
|-----------|-------------|----------|
| `FileNotFoundError` | No se encuentra la carpeta o archivo | Verificar que la ruta exista |
| `pl.exceptions.ComputeError` | Error en operaciones de Polars | Revisar estructura del JSONL |
| Sin archivo JSONL | No hay archivos `.jsonl` en la carpeta | Agregar archivo válido |

## Verificación del Output

### Leer el archivo Parquet generado

```python
import polars as pl

df = pl.read_parquet("vista_agregada.parquet")
print(df.head())
print(f"\nTotal de registros: {df.shape[0]}")
print(f"Rango de fechas: {df['dia_transaccion'].min()} a {df['dia_transaccion'].max()}")
```

## Notas Técnicas

- **Polars vs Pandas**: Se usa Polars por su mejor rendimiento en datasets grandes
- **Formato Parquet**: Optimizado para consultas analíticas y compresión
- **Manejo de campos anidados**: Polars soporta extracción eficiente de structs JSON
