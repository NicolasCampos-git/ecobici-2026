"""Generación de los reportes CSV de Gold y del resumen de calidad."""

from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow.parquet as pq


FILAS_POR_BLOQUE = 100_000
COLUMNAS_VIAJES = ["fecha_key", "id_estacion_origen", "id_usuario", "duracion_min", "es_circular"]
FORMATO_DECIMALES = {
    "duracion_por_rango_y_genero.csv": "%.1f",
    "viajes_circulares.csv": "%.1f",
    "calidad_por_anio.csv": "%.2f",
}


def contar_duraciones(
    viajes: pd.DataFrame, usuarios: pd.DataFrame,
    cantidades: Counter, duraciones: Counter,
) -> None:
    """Acumula solo los viajes con usuario asociado y una duración disponible."""
    posiciones = usuarios.index.get_indexer(viajes["id_usuario"])
    incluir = (posiciones >= 0) & viajes["duracion_min"].notna()
    if incluir.any():
        asociados = usuarios.iloc[posiciones[incluir]].assign(
            duracion_min=viajes.loc[incluir, "duracion_min"].to_numpy(),
        )
        duracion = asociados.groupby(["rango_etario", "genero"])["duracion_min"]
        cantidades.update(duracion.size().to_dict())
        duraciones.update(duracion.sum().to_dict())


def generar_reportes_gold(gold: Path) -> dict[str, pd.DataFrame]:
    """Lee una vez los viajes de Gold y prepara los primeros cuatro reportes."""
    fechas = pd.read_parquet(
        gold / "dim_fecha" / "data.parquet", columns=["fecha_key", "anio", "mes"],
    ).set_index("fecha_key")
    estaciones = pd.read_parquet(
        gold / "dim_estacion" / "data.parquet", columns=["id_estacion", "nombre_estacion"],
    ).set_index("id_estacion")["nombre_estacion"]
    usuarios = pd.read_parquet(
        gold / "dim_usuario" / "data.parquet", columns=["id_usuario", "rango_etario", "genero"],
    ).set_index("id_usuario")

    por_mes = Counter()
    por_estacion = Counter()
    circulares = Counter()
    cantidades = Counter()
    duraciones = Counter()
    with pq.ParquetFile(gold / "fact_viajes" / "data.parquet") as parquet:
        for lote in parquet.iter_batches(batch_size=FILAS_POR_BLOQUE, columns=COLUMNAS_VIAJES):
            viajes = lote.to_pandas().join(fechas, on="fecha_key")
            por_mes.update(viajes.groupby(["anio", "mes"]).size().to_dict())
            por_estacion.update(viajes.groupby(["anio", "id_estacion_origen"]).size().to_dict())
            circulares.update(viajes.groupby("anio")["es_circular"].sum().to_dict())
            contar_duraciones(viajes, usuarios, cantidades, duraciones)

        if sum(por_mes.values()) != parquet.metadata.num_rows:
            raise ValueError("Hay viajes de Gold sin año y mes en dim_fecha.")

    mensual = pd.DataFrame(
        ((anio, mes, cantidad) for (anio, mes), cantidad in sorted(por_mes.items())),
        columns=["anio", "mes", "cantidad_viajes"],
    )
    ranking = pd.DataFrame(
        ((anio, estacion, cantidad) for (anio, estacion), cantidad in por_estacion.items()),
        columns=["anio", "id_estacion", "cantidad_viajes"],
    ).sort_values(["anio", "cantidad_viajes", "id_estacion"], ascending=[True, False, True])
    ranking = ranking.groupby("anio").head(10).copy()
    ranking["ranking"] = ranking.groupby("anio").cumcount() + 1
    ranking["nombre_estacion"] = ranking["id_estacion"].map(estaciones)

    por_demografia = pd.DataFrame(
        ((rango, genero, cantidad, duraciones[rango, genero] / cantidad)
         for (rango, genero), cantidad in sorted(cantidades.items())),
        columns=["rango_etario", "genero", "cantidad_viajes", "duracion_promedio_min"],
    )
    anual = mensual.groupby("anio", as_index=False)["cantidad_viajes"].sum()
    anual = anual.rename(columns={"cantidad_viajes": "total_viajes"})
    anual["viajes_circulares"] = anual["anio"].map(circulares)
    anual["porcentaje_circulares"] = 100 * anual["viajes_circulares"] / anual["total_viajes"]

    return {
        "viajes_por_mes.csv": mensual,
        "top10_estaciones_por_anio.csv": ranking[["anio", "ranking", "nombre_estacion", "cantidad_viajes"]],
        "duracion_por_rango_y_genero.csv": por_demografia,
        "viajes_circulares.csv": anual,
    }


def contar_por_anio(ruta: Path) -> Counter:
    """Cuenta los viajes de Silver leyendo únicamente su año de origen."""
    cantidades = Counter()
    with pq.ParquetFile(ruta) as parquet:
        for lote in parquet.iter_batches(batch_size=FILAS_POR_BLOQUE, columns=["anio_fuente"]):
            cantidades.update(lote.to_pandas()["anio_fuente"].value_counts().to_dict())
    return cantidades


def generar_reporte_calidad(bronze: Path, silver: Path) -> pd.DataFrame:
    filas_bronze = {}
    for ruta in (bronze / "recorridos").glob("anio=*/data.parquet"):
        anio = int(ruta.parent.name.removeprefix("anio="))
        filas_bronze[anio] = pq.read_metadata(ruta).num_rows
    if not filas_bronze:
        raise ValueError("No se encontraron particiones de recorridos en Bronze.")

    filas_silver = contar_por_anio(silver / "viajes" / "data.parquet")
    filas_cuarentena = contar_por_anio(silver / "viajes_cuarentena" / "data.parquet")
    anios = sorted(filas_bronze.keys() | filas_silver.keys() | filas_cuarentena.keys())
    calidad = pd.DataFrame(
        ((anio, filas_bronze.get(anio, 0), filas_silver[anio], filas_cuarentena[anio]) for anio in anios),
        columns=["anio", "filas_bronze", "filas_silver", "filas_cuarentena"],
    )
    diferencia = calidad["filas_bronze"] != calidad["filas_silver"] + calidad["filas_cuarentena"]
    if diferencia.any():
        anios_inconsistentes = ", ".join(calidad.loc[diferencia, "anio"].astype(str))
        raise ValueError(f"Bronze no coincide con Silver más cuarentena para {anios_inconsistentes}.")

    denominador = calidad["filas_bronze"].replace(0, float("nan"))
    calidad["porcentaje_cuarentena"] = 100 * calidad["filas_cuarentena"] / denominador
    return calidad


def generar_reportes(bronze: Path, silver: Path, gold: Path) -> None:
    """Genera y reemplaza los cinco CSV de la Tarea 5."""
    tablas = generar_reportes_gold(gold)
    tablas["calidad_por_anio.csv"] = generar_reporte_calidad(bronze, silver)
    salida = gold / "reportes"
    salida.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".reportes-", dir=salida) as carpeta:
        temporal = Path(carpeta)
        for nombre, tabla in tablas.items():
            tabla.to_csv(
                temporal / nombre, index=False, encoding="utf-8", lineterminator="\n",
                float_format=FORMATO_DECIMALES.get(nombre),
            )
        for nombre in tablas:
            (temporal / nombre).replace(salida / nombre)

    print(f"Reportes: {len(tablas)} CSV generados en {salida}.", flush=True)
