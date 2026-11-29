"""Construcción del modelo estrella de la capa Gold a partir de Silver."""

from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


FILAS_POR_BLOQUE = 100_000
DIAS_SEMANA = dict(enumerate((
    "lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"
)))
RANGOS_ETARIOS = ["16-25", "26-35", "36-50", "51+"]

ESQUEMA_FECHA = pa.schema([
    ("fecha_key", pa.int64()),
    ("fecha", pa.date32()),
    ("anio", pa.int64()),
    ("mes", pa.int64()),
    ("dia", pa.int64()),
    ("dia_semana", pa.string()),
    ("es_fin_de_semana", pa.bool_()),
])
ESQUEMA_ESTACION = pa.schema([
    ("id_estacion", pa.int64()),
    ("nombre_estacion", pa.string()),
    ("primer_anio", pa.int64()),
    ("ultimo_anio", pa.int64()),
])
ESQUEMA_USUARIO = pa.schema([
    ("id_usuario", pa.string()),
    ("genero", pa.string()),
    ("edad", pa.int64()),
    ("rango_etario", pa.string()),
    ("anio_alta", pa.int64()),
])
ESQUEMA_FACT = pa.schema([
    ("id_viaje", pa.string()),
    ("fecha_key", pa.int64()),
    ("hora_inicio", pa.int64()),
    ("id_estacion_origen", pa.int64()),
    ("id_estacion_destino", pa.int64()),
    ("id_usuario", pa.string()),
    ("duracion_min", pa.float64()),
    ("es_circular", pa.bool_()),
])

COLUMNAS_DIMENSIONES_VIAJES = [
    "fecha_hora_inicio", "anio_fuente",
    "id_estacion_origen", "nombre_estacion_origen",
    "id_estacion_destino", "nombre_estacion_destino",
]
COLUMNAS_FACT = [
    "id_viaje", "fecha_hora_inicio", "id_estacion_origen", "id_estacion_destino",
    "id_usuario", "duracion_seg",
]


def clave_fecha(fechas: pd.Series) -> pd.Series:
    """Representa la fecha como un entero AAAAMMDD."""
    return (fechas.dt.year * 10_000 + fechas.dt.month * 100 + fechas.dt.day).astype("Int64")


def generar_dim_fecha(primera: pd.Timestamp, ultima: pd.Timestamp) -> pd.DataFrame:
    fechas = pd.Series(dtype="datetime64[ns]")
    if pd.notna(primera):
        fechas = pd.Series(pd.date_range(primera.normalize(), ultima.normalize(), freq="D"))
    dia_semana = fechas.dt.day_of_week
    return pd.DataFrame({
        "fecha_key": clave_fecha(fechas),
        "fecha": fechas.dt.date,
        "anio": fechas.dt.year,
        "mes": fechas.dt.month,
        "dia": fechas.dt.day,
        "dia_semana": dia_semana.map(DIAS_SEMANA),
        "es_fin_de_semana": dia_semana.ge(5),
    })


def generar_dim_estacion(apariciones: set[tuple]) -> pd.DataFrame:
    estaciones = pd.DataFrame(apariciones, columns=["id_estacion", "nombre_estacion", "anio_fuente"])
    anios = estaciones.groupby("id_estacion")["anio_fuente"].agg(primer_anio="min", ultimo_anio="max")
    nombres = estaciones.sort_values(["anio_fuente", "nombre_estacion"], ascending=[False, True])
    nombres = nombres.drop_duplicates("id_estacion").set_index("id_estacion")["nombre_estacion"]
    return anios.join(nombres).reset_index()[ESQUEMA_ESTACION.names]


def dimensiones_de_viajes(origen: pq.ParquetFile) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Lee las fechas extremas y las combinaciones de estación, nombre y año."""
    primera = ultima = pd.NaT
    apariciones = set()
    for lote in origen.iter_batches(batch_size=FILAS_POR_BLOQUE, columns=COLUMNAS_DIMENSIONES_VIAJES):
        viajes = lote.to_pandas()
        fechas = viajes["fecha_hora_inicio"]
        menor, mayor = fechas.min(), fechas.max()
        primera = menor if pd.isna(primera) else min(primera, menor)
        ultima = mayor if pd.isna(ultima) else max(ultima, mayor)
        for tipo in ("origen", "destino"):
            estaciones = viajes[[f"id_estacion_{tipo}", f"nombre_estacion_{tipo}", "anio_fuente"]]
            apariciones.update(estaciones.drop_duplicates().itertuples(index=False, name=None))
    return generar_dim_fecha(primera, ultima), generar_dim_estacion(apariciones)


def generar_dim_usuario(ruta: Path) -> pd.DataFrame:
    usuarios = pd.read_parquet(ruta, columns=["id_usuario", "genero", "edad", "fecha_alta"])
    usuarios["rango_etario"] = pd.cut(
        usuarios["edad"], bins=[15, 25, 35, 50, 90], labels=RANGOS_ETARIOS
    ).astype("string").fillna("DESCONOCIDO")
    usuarios["anio_alta"] = usuarios["fecha_alta"].dt.year.astype("Int64")
    return usuarios[ESQUEMA_USUARIO.names]


def generar_fact_viajes(viajes: pd.DataFrame) -> pd.DataFrame:
    inicio = viajes["fecha_hora_inicio"]
    return pd.DataFrame({
        "id_viaje": viajes["id_viaje"],
        "fecha_key": clave_fecha(inicio),
        "hora_inicio": inicio.dt.hour,
        "id_estacion_origen": viajes["id_estacion_origen"],
        "id_estacion_destino": viajes["id_estacion_destino"],
        "id_usuario": viajes["id_usuario"],
        "duracion_min": viajes["duracion_seg"].div(60).round(1),
        "es_circular": viajes["id_estacion_origen"].eq(viajes["id_estacion_destino"]),
    })


def guardar_fact_viajes(
    origen: pq.ParquetFile, destino: Path,
    fechas: pd.Series, estaciones: pd.Series, usuarios: pd.Index,
) -> tuple[int, int, int]:
    filas = sin_id_usuario = sin_coincidencia = 0
    with pq.ParquetWriter(destino, ESQUEMA_FACT) as salida:
        for lote in origen.iter_batches(batch_size=FILAS_POR_BLOQUE, columns=COLUMNAS_FACT):
            fact = generar_fact_viajes(lote.to_pandas())
            if not fact["fecha_key"].isin(fechas).all():
                raise ValueError("Hay viajes sin una fecha de inicio presente en dim_fecha.")
            for columna in ("id_estacion_origen", "id_estacion_destino"):
                if not fact[columna].isin(estaciones).all():
                    raise ValueError(f"Hay viajes con {columna} ausente de dim_estacion.")
            ids_usuario = fact["id_usuario"]
            sin_id_usuario += int(ids_usuario.isna().sum())
            sin_coincidencia += int((ids_usuario.notna() & (usuarios.get_indexer(ids_usuario) == -1)).sum())
            salida.write_table(pa.Table.from_pandas(fact, schema=ESQUEMA_FACT, preserve_index=False))
            filas += len(fact)
    if filas != origen.metadata.num_rows:
        raise RuntimeError("No coincide el total de fact_viajes con silver/viajes.")
    return filas, sin_id_usuario, sin_coincidencia


def construir_gold(silver: Path, gold: Path) -> None:
    """Construye, verifica y guarda las cuatro tablas Gold a partir de Silver."""
    gold.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".gold-", dir=gold) as carpeta:
        temporal = Path(carpeta)
        usuarios = generar_dim_usuario(silver / "usuarios" / "data.parquet")
        with pq.ParquetFile(silver / "viajes" / "data.parquet") as origen:
            fechas, estaciones = dimensiones_de_viajes(origen)
            dimensiones = (
                ("dim_fecha", fechas, ESQUEMA_FECHA, "fecha_key"),
                ("dim_estacion", estaciones, ESQUEMA_ESTACION, "id_estacion"),
                ("dim_usuario", usuarios, ESQUEMA_USUARIO, "id_usuario"),
            )
            for nombre, datos, esquema, clave in dimensiones:
                if datos[clave].hasnans or not datos[clave].is_unique:
                    raise ValueError(f"La clave {clave} de {nombre} tiene valores nulos o repetidos.")
                tabla = pa.Table.from_pandas(datos, schema=esquema, preserve_index=False)
                pq.write_table(tabla, temporal / f"{nombre}.parquet")
            filas, sin_id_usuario, sin_coincidencia = guardar_fact_viajes(
                origen, temporal / "fact_viajes.parquet",
                fechas["fecha_key"], estaciones["id_estacion"], pd.Index(usuarios["id_usuario"]),
            )

        tablas = [(nombre, esquema, len(datos)) for nombre, datos, esquema, _ in dimensiones]
        tablas.append(("fact_viajes", ESQUEMA_FACT, filas))
        for nombre, esquema, total in tablas:
            with pq.ParquetFile(temporal / f"{nombre}.parquet") as parquet:
                if parquet.schema_arrow != esquema or parquet.metadata.num_rows != total:
                    raise RuntimeError(f"No coincide el esquema o el total de filas de {nombre}.")
        for nombre, _, _ in tablas:
            (gold / nombre).mkdir(exist_ok=True)
        for nombre, _, _ in tablas:
            (temporal / f"{nombre}.parquet").replace(gold / nombre / "data.parquet")

    print(
        f"Gold: {len(fechas)} fechas, {len(estaciones)} estaciones, "
        f"{len(usuarios)} usuarios y {filas} viajes."
    )
    print(f"Gold: {sin_id_usuario} viajes sin ID de usuario y {sin_coincidencia} con ID sin coincidencia.", flush=True)
