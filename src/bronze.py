"""Ingesta de los archivos de origen en la capa Bronze."""

import csv
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from io import TextIOWrapper
from itertools import chain
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import BinaryIO, TextIO
from zipfile import BadZipFile, ZipFile

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


FILAS_POR_BLOQUE = 100_000
CSV_RECORRIDOS = {
    2016: "recorridos-realizados-2016.csv",
    2019: "trips_2019.csv",
    2024: "badata_ecobici_recorridos_realizados_2024.csv",
}
FUENTES = {
    "recorridos": {anio: f"recorridos-realizados-{anio}.zip" for anio in CSV_RECORRIDOS},
    "usuarios": {
        2016: "usuarios-ecobici-2016.csv",
        2019: "usuarios_ecobici_2019.csv",
        2024: "usuarios_ecobici_2024.csv",
    },
}


def leer_encabezado(origen: TextIO) -> list[str]:
    """Lee los nombres literales y omite las líneas iniciales en blanco."""
    for linea in origen:
        if linea.strip(" \t\r\n"):
            return next(csv.reader(chain((linea,), origen)))
    raise pd.errors.EmptyDataError("El CSV no contiene un encabezado.")


@contextmanager
def abrir_csv(
    ruta: Path, anio: int
) -> Iterator[tuple[Path | BinaryIO, str | None, list[str]]]:
    """Entrega el origen, la compresión para pandas y el encabezado literal."""
    if ruta.suffix.lower() == ".csv":
        with ruta.open(encoding="utf-8-sig", newline="") as origen:
            encabezado = leer_encabezado(origen)
        yield ruta, None, encabezado
        return

    with ZipFile(ruta) as archivo:
        entradas = archivo.infolist()
        archivos_csv = [
            entrada
            for entrada in entradas
            if not entrada.is_dir() and entrada.filename.lower().endswith(".csv")
        ]
        zip_simple = len(entradas) == 1 and bool(archivos_csv)
        if zip_simple:
            entrada_csv = archivos_csv[0]
        else:
            nombre_csv = CSV_RECORRIDOS[anio]
            coincidencias = [
                entrada for entrada in archivos_csv if Path(entrada.filename).name == nombre_csv
            ]
            if len(coincidencias) != 1:
                raise ValueError(f"Se esperaba una sola entrada llamada {nombre_csv} en el ZIP.")
            entrada_csv = coincidencias[0]

        with TextIOWrapper(archivo.open(entrada_csv), encoding="utf-8-sig", newline="") as origen:
            encabezado = leer_encabezado(origen)

        if zip_simple:
            yield ruta, "zip", encabezado
        else:
            with archivo.open(entrada_csv) as origen:
                yield origen, None, encabezado


def escribir_parquet(
    bloques: Iterator[pd.DataFrame], ruta: Path, metadatos: dict[str, str], encabezado: list[str]
) -> int:
    """Escribe los bloques en un único Parquet y devuelve la cantidad de filas."""
    primer_bloque = next(bloques)
    reservadas = [columna for columna in metadatos if columna in encabezado]
    if reservadas:
        raise ValueError(f"El CSV ya contiene columnas reservadas: {', '.join(reservadas)}.")

    columnas = [*encabezado, *metadatos]
    esquema = pa.schema([(columna, pa.string()) for columna in columnas])
    esquema_pandas = pa.schema(
        [(columna, pa.string()) for columna in [*primer_bloque.columns, *metadatos]]
    )
    total_filas = 0
    with pq.ParquetWriter(ruta, esquema) as parquet:
        for bloque in chain((primer_bloque,), bloques):
            tabla = pa.Table.from_pandas(
                bloque.assign(**metadatos), schema=esquema_pandas, preserve_index=False
            )
            parquet.write_table(tabla.rename_columns(columnas))
            total_filas += tabla.num_rows
    return total_filas


def ingestar_archivo(ruta: Path, anio: int, destino: Path) -> int:
    """Carga un CSV o ZIP de origen en la partición del año indicado."""
    metadatos = {
        "_archivo_origen": ruta.name,
        "_fecha_ingesta": datetime.now().isoformat(timespec="seconds"),
        "_anio": str(anio),
    }
    carpeta = destino / f"anio={anio}"
    carpeta.mkdir(parents=True, exist_ok=True)

    with TemporaryDirectory(prefix=".bronze-", dir=carpeta) as temporal:
        parquet_temporal = Path(temporal) / "data.parquet"
        with abrir_csv(ruta, anio) as (origen, compresion, encabezado):
            with pd.read_csv(
                origen,
                compression=compresion,
                dtype=str,
                encoding="utf-8-sig",
                keep_default_na=False,
                chunksize=FILAS_POR_BLOQUE,
            ) as bloques:
                total_filas = escribir_parquet(bloques, parquet_temporal, metadatos, encabezado)

        parquet_temporal.replace(carpeta / "data.parquet")
    return total_filas


def ingestar_bronze(raw: Path, bronze: Path) -> None:
    """Ingesta los recorridos y los usuarios de los tres años."""
    faltantes = [
        nombre
        for archivos in FUENTES.values()
        for nombre in archivos.values()
        if not (raw / nombre).is_file()
    ]
    if faltantes:
        raise FileNotFoundError(f"Faltan archivos en {raw}: {', '.join(faltantes)}.")

    for tipo, archivos in FUENTES.items():
        for anio, nombre in archivos.items():
            print(f"Ingestando {tipo} {anio} ({nombre})...", flush=True)
            try:
                total_filas = ingestar_archivo(raw / nombre, anio, bronze / tipo)
            except (OSError, ValueError, BadZipFile) as error:
                raise RuntimeError(f"{tipo} {anio} ({nombre}): {error}") from error
            print(f"{tipo} {anio}: {total_filas} filas escritas.", flush=True)
