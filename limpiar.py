"""Borra los insumos recuperables y las tablas Parquet. Conserva los reportes CSV."""

import argparse
import sys
from hashlib import file_digest
from pathlib import Path
from zipfile import BadZipFile, ZipFile
from zlib import error as ErrorDeCompresion

from iniciar import INSUMOS


SALIDAS = (
    "bronze/recorridos/anio=2016/data.parquet",
    "bronze/recorridos/anio=2019/data.parquet",
    "bronze/recorridos/anio=2024/data.parquet",
    "bronze/usuarios/anio=2016/data.parquet",
    "bronze/usuarios/anio=2019/data.parquet",
    "bronze/usuarios/anio=2024/data.parquet",
    "silver/usuarios/data.parquet",
    "silver/viajes/data.parquet",
    "silver/viajes_cuarentena/data.parquet",
    "gold/dim_estacion/data.parquet",
    "gold/dim_fecha/data.parquet",
    "gold/dim_usuario/data.parquet",
    "gold/fact_viajes/data.parquet",
)


def verificar_insumos(paquete: Path, locales: dict[str, Path]) -> None:
    """Comprueba que el ZIP permita recuperar los insumos sin perder cambios locales."""
    with ZipFile(paquete) as archivo:
        miembros = set(archivo.namelist())
        faltantes = [nombre for nombre in INSUMOS if nombre not in miembros]
        if faltantes:
            raise ValueError(f"Faltan insumos en {paquete.name}: {', '.join(faltantes)}.")

        for nombre in INSUMOS:
            with archivo.open(nombre) as miembro:
                esperado = file_digest(miembro, "sha256").digest()

            if nombre in locales:
                with locales[nombre].open("rb") as local:
                    if file_digest(local, "sha256").digest() != esperado:
                        raise ValueError(f"El insumo local {nombre} difiere del ZIP de distribución.")


def limpiar(raiz: Path) -> int:
    """Elimina únicamente los archivos de trabajo conocidos y devuelve su cantidad."""
    raiz = raiz.resolve()
    datos = raiz / "data"
    raw = datos / "raw"
    candidatos = [raw / nombre for nombre in INSUMOS] + [datos / nombre for nombre in SALIDAS]

    archivos = []
    for ruta in candidatos:
        if ruta.resolve() != ruta:
            raise ValueError(f"La ruta contiene un enlace simbólico: {ruta.relative_to(raiz)}.")
        if ruta.is_file():
            archivos.append(ruta)
        elif ruta.exists():
            raise ValueError(f"Se esperaba un archivo en {ruta.relative_to(raiz)}.")

    locales = {ruta.name: ruta for ruta in archivos if ruta.parent == raw}
    if locales:
        verificar_insumos(raiz / "docs" / "DatosEcobici.zip", locales)

    for ruta in archivos:
        ruta.unlink(missing_ok=True)
    return len(archivos)


def main() -> int:
    argparse.ArgumentParser(description=__doc__).parse_args()
    try:
        borrados = limpiar(Path(__file__).resolve().parent)
    except (OSError, ValueError, BadZipFile, ErrorDeCompresion) as error:
        print(f"No se pudo completar el reinicio local: {error}", file=sys.stderr)
        return 1

    print(f"Archivos de trabajo borrados: {borrados}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
