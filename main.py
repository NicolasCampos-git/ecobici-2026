"""Punto de entrada del proyecto Ecobici."""

import sys
from pathlib import Path

from src.bronze import ingestar_bronze
from src.gold import construir_gold
from src.reportes import generar_reportes
from src.silver import construir_silver


def main() -> int:
    datos = Path(__file__).resolve().parent / "data"
    try:
        ingestar_bronze(datos / "raw", datos / "bronze")
    except (OSError, RuntimeError) as error:
        print(f"No se pudo completar la ingesta Bronze: {error}", file=sys.stderr)
        return 1
    try:
        construir_silver(datos / "bronze", datos / "silver")
    except (OSError, RuntimeError, ValueError) as error:
        print(f"No se pudo completar la capa Silver: {error}", file=sys.stderr)
        return 1
    try:
        construir_gold(datos / "silver", datos / "gold")
    except (OSError, RuntimeError, ValueError) as error:
        print(f"No se pudo completar la capa Gold: {error}", file=sys.stderr)
        return 1
    try:
        generar_reportes(datos / "bronze", datos / "silver", datos / "gold")
    except (OSError, RuntimeError, ValueError) as error:
        print(f"No se pudieron generar los reportes: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
