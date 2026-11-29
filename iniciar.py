"""Prepara los insumos de data/raw/ desde el ZIP de distribución."""

import sys
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile
from zlib import error as ErrorDeCompresion


INSUMOS = (
    "recorridos-realizados-2016.zip",
    "recorridos-realizados-2019.zip",
    "recorridos-realizados-2024.zip",
    "usuarios-ecobici-2016.csv",
    "usuarios_ecobici_2019.csv",
    "usuarios_ecobici_2024.csv",
)


def preparar_datos(paquete: Path, raw: Path) -> int:
    """Copia los insumos faltantes y devuelve la cantidad de archivos publicados."""
    faltantes = [nombre for nombre in INSUMOS if not (raw / nombre).is_file()]
    if not faltantes:
        return 0

    if not paquete.is_file():
        raise FileNotFoundError(f"Colocá el ZIP de distribución en {paquete}.")

    publicados = 0
    with ZipFile(paquete) as archivo:
        miembros = set(archivo.namelist())
        ausentes = [nombre for nombre in faltantes if nombre not in miembros]
        if ausentes:
            raise ValueError(f"Faltan insumos en {paquete.name}: {', '.join(ausentes)}.")

        raw.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix=".iniciar-", dir=raw) as temporal:
            carpeta_temporal = Path(temporal)
            for nombre in faltantes:
                with archivo.open(nombre) as origen, (carpeta_temporal / nombre).open("wb") as copia:
                    copyfileobj(origen, copia)

            for nombre in faltantes:
                destino = raw / nombre
                try:
                    # Publica el archivo completo sin sustituir una copia existente.
                    destino.hardlink_to(carpeta_temporal / nombre)
                except FileExistsError:
                    if not destino.is_file():
                        raise
                else:
                    publicados += 1

    return publicados


def main() -> int:
    raiz = Path(__file__).resolve().parent
    try:
        publicados = preparar_datos(raiz / "docs" / "DatosEcobici.zip", raiz / "data" / "raw")
    except (OSError, ValueError, BadZipFile, ErrorDeCompresion) as error:
        print(f"No se pudieron preparar los insumos: {error}", file=sys.stderr)
        return 1

    print(f"Los seis insumos están en data/raw/. Archivos extraídos: {publicados}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
