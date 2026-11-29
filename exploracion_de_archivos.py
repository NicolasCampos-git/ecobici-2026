"""Explora los CSV de Ecobici y muestra la evidencia para la Tarea 1."""

import csv
import sys
from contextlib import contextmanager
from io import TextIOWrapper
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import pandas as pd


RUTA_ZIP = Path(__file__).resolve().parent / "docs" / "DatosEcobici.zip"
CODIFICACION = "utf-8-sig"
FUENTES = {
    "Recorridos": {
        2016: "recorridos-realizados-2016.zip",
        2019: "recorridos-realizados-2019.zip",
        2024: "recorridos-realizados-2024.zip",
    },
    "Usuarios": {
        2016: "usuarios-ecobici-2016.csv",
        2019: "usuarios_ecobici_2019.csv",
        2024: "usuarios_ecobici_2024.csv",
    },
}
CAMPOS_EJEMPLO = {
    "Recorridos": (
        "fecha_origen_recorrido",
        "fecha_destino_recorrido",
        "duracion_recorrido",
    ),
    "Usuarios": ("fecha_alta", "hora_alta"),
}
NOMBRES_SEPARADORES = {",": "coma (,)", ";": "punto y coma (;)"}


@contextmanager
def abrir_origen_csv(paquete: ZipFile, miembro: str):
    """Entrega el ZIP que contiene el CSV y el nombre de la entrada."""
    if miembro.endswith(".csv"):
        yield paquete, miembro
        return

    with paquete.open(miembro) as entrada, ZipFile(entrada) as zip_interno:
        archivos = [
            entrada.filename
            for entrada in zip_interno.infolist()
            if not entrada.is_dir() and entrada.filename.lower().endswith(".csv")
        ]
        if len(archivos) != 1:
            raise ValueError(f"Se esperaba un CSV en el ZIP interno y se encontraron {len(archivos)}.")
        yield zip_interno, archivos[0]


def contar_filas(archivo: ZipFile, nombre_csv: str, separador: str) -> int:
    """Cuenta registros CSV de a uno, incluso si abarcan varias líneas."""
    with archivo.open(nombre_csv) as origen:
        with TextIOWrapper(origen, encoding=CODIFICACION, newline="") as texto:
            filas = csv.reader(texto, delimiter=separador)
            next(filas, None)
            return sum(1 for fila in filas if fila and (len(fila) > 1 or fila[0].strip()))


def explorar_csv(archivo: ZipFile, nombre_csv: str, tipo: str, anio: int) -> None:
    print(f"\n=== {tipo} {anio} ===")
    print(f"CSV: {nombre_csv}", flush=True)

    with archivo.open(nombre_csv) as origen:
        encabezado = origen.readline().decode(CODIFICACION)
    separador = csv.Sniffer().sniff(encabezado, delimiters=",;").delimiter

    with archivo.open(nombre_csv) as origen:
        muestra = pd.read_csv(
            origen,
            sep=separador,
            encoding=CODIFICACION,
            nrows=1000,
            dtype=str,
            keep_default_na=False,
        )

    print(f"Separador: {NOMBRES_SEPARADORES[separador]}")
    print(f"Filas en la muestra: {len(muestra)}")
    print("Columnas:")
    for columna in muestra.columns:
        print(f"  - {columna}")

    columnas_ejemplo = [campo for campo in CAMPOS_EJEMPLO[tipo] if campo in muestra.columns]
    if columnas_ejemplo and not muestra.empty:
        print("Valores de ejemplo (cada línea corresponde a una fila):")
        print(muestra[columnas_ejemplo].head(3).to_string(index=False))

    print("Contando filas del CSV completo...", flush=True)
    print(f"Total de filas: {contar_filas(archivo, nombre_csv, separador)}", flush=True)


def explorar_paquete(ruta_zip: Path) -> None:
    with ZipFile(ruta_zip) as paquete:
        for tipo, archivos in FUENTES.items():
            for anio, miembro in archivos.items():
                nombre_csv = miembro
                try:
                    with abrir_origen_csv(paquete, miembro) as (archivo, nombre_csv):
                        explorar_csv(archivo, nombre_csv, tipo, anio)
                except (OSError, ValueError, KeyError, csv.Error, BadZipFile) as error:
                    raise RuntimeError(f"{tipo} {anio}, {nombre_csv}: {error}") from error


def ejecutar_exploracion() -> int:
    try:
        explorar_paquete(RUTA_ZIP)
    except (OSError, BadZipFile, RuntimeError) as error:
        print(f"No se pudo completar la exploración de {RUTA_ZIP}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(ejecutar_exploracion())
