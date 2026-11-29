"""Normalización y controles de calidad de los datos de Bronze para la capa Silver."""

from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


FILAS_POR_BLOQUE = 100_000

ESQUEMA_VIAJES = {
    "id_viaje": "string",
    "fecha_hora_inicio": "datetime64[ns]",
    "fecha_hora_fin": "datetime64[ns]",
    "duracion_seg": "Int64",
    "id_estacion_origen": "Int64",
    "nombre_estacion_origen": "string",
    "id_estacion_destino": "Int64",
    "nombre_estacion_destino": "string",
    "id_usuario": "string",
    "anio_fuente": "Int64",
}
ESQUEMA_CUARENTENA = {**ESQUEMA_VIAJES, "motivo": "string"}
ESQUEMA_USUARIOS = {
    "id_usuario": "string",
    "genero": "string",
    "edad": "Int64",
    "fecha_alta": "datetime64[ns]",
    "anio_fuente": "Int64",
}

COLUMNAS_VIAJES_COMUNES = {
    "fecha_origen_recorrido": "fecha_hora_inicio",
    "fecha_destino_recorrido": "fecha_hora_fin",
    "id_estacion_origen": "id_estacion_origen",
    "nombre_estacion_origen": "nombre_estacion_origen",
    "id_estacion_destino": "id_estacion_destino",
    "nombre_estacion_destino": "nombre_estacion_destino",
}
MAPEO_VIAJES = {
    2016: COLUMNAS_VIAJES_COMUNES,
    2019: {
        **COLUMNAS_VIAJES_COMUNES,
        "Id_recorrido": "id_viaje",
        "duracion_recorrido": "duracion_seg",
        "id_usuario": "id_usuario",
    },
    2024: {
        **COLUMNAS_VIAJES_COMUNES,
        "id_recorrido": "id_viaje",
        "duracion_recorrido": "duracion_seg",
        "id_usuario": "id_usuario",
    },
}

COLUMNAS_USUARIOS_COMUNES = {
    "genero_usuario": "genero",
    "edad_usuario": "edad",
    "fecha_alta": "fecha_alta",
    "hora_alta": "hora_alta",
}
MAPEO_USUARIOS = {
    2016: {"id_usuario": "id_usuario", **COLUMNAS_USUARIOS_COMUNES},
    2019: {"ID_usuario": "id_usuario", **COLUMNAS_USUARIOS_COMUNES},
    2024: {"id_usuario": "id_usuario", **COLUMNAS_USUARIOS_COMUNES},
}
FORMATO_VIAJES = "%Y-%m-%d %H:%M:%S"
FORMATOS_ALTA = {
    2016: "%d-%m-%y %I:%M:%S %p",
    2019: "%Y-%m-%d %H:%M:%S",
    2024: "%Y-%m-%d %H:%M:%S",
}
MAPEO_GENERO = {
    "F": "F",
    "FEMALE": "F",
    "FEMENINO": "F",
    "M": "M",
    "MALE": "M",
    "MASCULINO": "M",
    "OTHER": "OTRO",
    "OTRO": "OTRO",
    "X": "OTRO",
}


def texto_o_nulo(valores: pd.Series) -> pd.Series:
    """Quita espacios externos y representa el texto vacío con un nulo."""
    valores = valores.astype("string").str.strip()
    return valores.replace("", pd.NA)


def convertir_entero(valores: pd.Series) -> pd.Series:
    """Convierte a entero anulable y deja como nulos los valores no enteros."""
    numeros = pd.to_numeric(valores, errors="coerce")
    en_rango = numeros.ge(-(2**63)) & numeros.lt(2**63)
    return numeros.where(en_rango & numeros.mod(1).eq(0)).astype("Int64")


def normalizar_viajes(df: pd.DataFrame, anio: int, filas_anteriores: int) -> pd.DataFrame:
    mapeo = MAPEO_VIAJES[anio]
    viajes = df[list(mapeo)].rename(columns=mapeo)
    for columna in ("fecha_hora_inicio", "fecha_hora_fin"):
        viajes[columna] = pd.to_datetime(
            texto_o_nulo(viajes[columna]), format=FORMATO_VIAJES, errors="coerce"
        )

    for extremo in ("origen", "destino"):
        columna_id = f"id_estacion_{extremo}"
        codigos = texto_o_nulo(viajes[columna_id])
        if anio == 2019:
            codigos = codigos.str.extract(r"^([0-9]+)BAEcobici$", expand=False)
        viajes[columna_id] = convertir_entero(codigos)
        columna_nombre = f"nombre_estacion_{extremo}"
        viajes[columna_nombre] = (
            texto_o_nulo(viajes[columna_nombre]).str.upper().str.replace(r"\s+", " ", regex=True)
        )

    if anio == 2016:
        posiciones = range(filas_anteriores + 1, filas_anteriores + len(viajes) + 1)
        viajes["id_viaje"] = pd.array([f"{anio}-{fila}" for fila in posiciones], dtype="string")
        viajes["id_usuario"] = pd.NA
        duraciones = (viajes["fecha_hora_fin"] - viajes["fecha_hora_inicio"]).dt.total_seconds()
    else:
        viajes["id_viaje"] = texto_o_nulo(viajes["id_viaje"])
        if viajes["id_viaje"].isna().any():
            raise ValueError(f"Hay viajes de {anio} sin ID de origen.")
        viajes["id_usuario"] = texto_o_nulo(viajes["id_usuario"])
        duraciones = texto_o_nulo(viajes["duracion_seg"])
        if anio == 2019:
            tiene_comas = duraciones.str.contains(",", regex=False, na=False)
            miles = duraciones.str.fullmatch(r"[+-]?[0-9]{1,3}(,[0-9]{3})+", na=False)
            duraciones = duraciones.where(~tiene_comas | miles).str.replace(",", "", regex=False)

    viajes["duracion_seg"] = convertir_entero(duraciones)
    viajes["anio_fuente"] = anio
    return viajes[list(ESQUEMA_VIAJES)].astype(ESQUEMA_VIAJES)


def aplicar_calidad(
    viajes: pd.DataFrame, ids_vistos: set[str]
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Conserva el primer motivo de rechazo para cada viaje."""
    ids = viajes["id_viaje"]
    duplicados = ids.duplicated() | ids.map(ids_vistos.__contains__)
    ids_vistos.update(ids)
    inicio = viajes["fecha_hora_inicio"]
    fin = viajes["fecha_hora_fin"]
    estaciones = viajes[["id_estacion_origen", "id_estacion_destino"]]
    reglas = (
        ("FECHA_INVALIDA", inicio.isna() | fin.isna()),
        ("ESTACION_NULA", estaciones.isna().any(axis=1)),
        ("FIN_ANTERIOR_A_INICIO", fin.lt(inicio)),
        ("DURACION_MAYOR_24H", viajes["duracion_seg"].gt(86_400).fillna(False)),
        ("DUPLICADO", duplicados),
    )
    motivo = pd.Series(pd.NA, index=viajes.index, dtype="string")
    for nombre, falla in reglas:
        motivo = motivo.mask(motivo.isna() & falla, nombre)

    validos = viajes.loc[motivo.isna()]
    cuarentena = viajes.loc[motivo.notna()].assign(motivo=motivo[motivo.notna()])
    return validos, cuarentena


def normalizar_usuarios(df: pd.DataFrame, anio: int) -> pd.DataFrame:
    mapeo = MAPEO_USUARIOS[anio]
    usuarios = df[list(mapeo)].rename(columns=mapeo)
    usuarios["id_usuario"] = texto_o_nulo(usuarios["id_usuario"])
    genero = texto_o_nulo(usuarios["genero"]).str.upper()
    usuarios["genero"] = genero.map(MAPEO_GENERO).fillna("DESCONOCIDO")
    edad = convertir_entero(texto_o_nulo(usuarios["edad"]))
    usuarios["edad"] = edad.where(edad.between(16, 90))
    fecha_alta = texto_o_nulo(usuarios["fecha_alta"]) + " " + texto_o_nulo(usuarios["hora_alta"])
    usuarios["fecha_alta"] = pd.to_datetime(fecha_alta, format=FORMATOS_ALTA[anio], errors="coerce")
    usuarios["anio_fuente"] = anio
    return usuarios[list(ESQUEMA_USUARIOS)].astype(ESQUEMA_USUARIOS)


def validar_esquema(df: pd.DataFrame, esquema: dict[str, str]) -> None:
    actual = list(df.dtypes.astype(str).items())
    if actual != list(esquema.items()):
        raise ValueError(f"Esquema Silver incorrecto. Esperado {esquema}, obtenido {dict(actual)}.")


def esquema_parquet(esquema: dict[str, str]) -> pa.Schema:
    vacio = pd.DataFrame({nombre: pd.Series(dtype=tipo) for nombre, tipo in esquema.items()})
    return pa.Schema.from_pandas(vacio, preserve_index=False)


def guardar_viajes(bronze: Path, temporal: Path) -> tuple[int, int]:
    esquema_viajes = esquema_parquet(ESQUEMA_VIAJES)
    esquema_cuarentena = esquema_parquet(ESQUEMA_CUARENTENA)
    ids_vistos: set[str] = set()
    total_validos = total_rechazados = 0
    with (
        pq.ParquetWriter(temporal / "viajes.parquet", esquema_viajes) as salida_viajes,
        pq.ParquetWriter(temporal / "viajes_cuarentena.parquet", esquema_cuarentena) as salida_cuarentena,
    ):
        for anio, mapeo in MAPEO_VIAJES.items():
            filas = validos_anio = rechazados_anio = 0
            ruta = bronze / "recorridos" / f"anio={anio}" / "data.parquet"
            with pq.ParquetFile(ruta) as origen:
                faltantes = mapeo.keys() - set(origen.schema_arrow.names)
                if faltantes:
                    raise ValueError(f"Faltan columnas de viajes de {anio}: {', '.join(sorted(faltantes))}.")
                for lote in origen.iter_batches(batch_size=FILAS_POR_BLOQUE, columns=list(mapeo)):
                    viajes = normalizar_viajes(lote.to_pandas(), anio, filas)
                    validos, cuarentena = aplicar_calidad(viajes, ids_vistos)
                    validar_esquema(validos, ESQUEMA_VIAJES)
                    validar_esquema(cuarentena, ESQUEMA_CUARENTENA)
                    if not validos.empty:
                        tabla = pa.Table.from_pandas(validos, schema=esquema_viajes, preserve_index=False)
                        salida_viajes.write_table(tabla)
                    if not cuarentena.empty:
                        tabla = pa.Table.from_pandas(
                            cuarentena, schema=esquema_cuarentena, preserve_index=False
                        )
                        salida_cuarentena.write_table(tabla)
                    filas += lote.num_rows
                    validos_anio += len(validos)
                    rechazados_anio += len(cuarentena)
                if validos_anio + rechazados_anio != origen.metadata.num_rows:
                    raise RuntimeError(f"No concilian los viajes de {anio} entre Bronze y Silver.")
            total_validos += validos_anio
            total_rechazados += rechazados_anio
            print(
                f"Silver {anio}: {filas} viajes de Bronze, {validos_anio} válidos, "
                f"{rechazados_anio} en cuarentena.",
                flush=True,
            )
    return total_validos, total_rechazados


def guardar_usuarios(bronze: Path, destino: Path) -> int:
    tablas = []
    for anio, mapeo in MAPEO_USUARIOS.items():
        ruta = bronze / "usuarios" / f"anio={anio}" / "data.parquet"
        tablas.append(normalizar_usuarios(pd.read_parquet(ruta, columns=list(mapeo)), anio))
    usuarios = pd.concat(tablas, ignore_index=True).dropna(subset=["id_usuario"])
    usuarios = usuarios.sort_values("anio_fuente", ascending=False, kind="stable")
    usuarios = usuarios.sort_values("fecha_alta", ascending=False, kind="stable")
    usuarios = usuarios.drop_duplicates(subset=["id_usuario"], keep="first")
    validar_esquema(usuarios, ESQUEMA_USUARIOS)
    usuarios.to_parquet(destino, index=False)
    return len(usuarios)


def validar_parquet(ruta: Path, esquema: dict[str, str], filas: int) -> None:
    """Comprueba el esquema guardado y el total sin cargar toda la tabla."""
    with pq.ParquetFile(ruta) as parquet:
        if parquet.metadata.num_rows != filas:
            raise RuntimeError(f"No coincide el total de filas en {ruta.name}.")
        muestra = next(parquet.iter_batches(batch_size=1), None)
        tabla = parquet.read() if muestra is None else muestra
        validar_esquema(tabla.to_pandas(), esquema)


def construir_silver(bronze: Path, silver: Path) -> None:
    """Construye y verifica las tres salidas de Silver a partir de Bronze."""
    silver.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".silver-", dir=silver) as carpeta_temporal:
        temporal = Path(carpeta_temporal)
        validos, rechazados = guardar_viajes(bronze, temporal)
        usuarios = guardar_usuarios(bronze, temporal / "usuarios.parquet")
        tablas = (
            ("viajes", ESQUEMA_VIAJES, validos),
            ("viajes_cuarentena", ESQUEMA_CUARENTENA, rechazados),
            ("usuarios", ESQUEMA_USUARIOS, usuarios),
        )
        for nombre, esquema, filas in tablas:
            validar_parquet(temporal / f"{nombre}.parquet", esquema, filas)
        for nombre, _, _ in tablas:
            (silver / nombre).mkdir(exist_ok=True)
        for nombre, _, _ in tablas:
            (temporal / f"{nombre}.parquet").replace(silver / nombre / "data.parquet")
    print(f"Silver: {usuarios} usuarios únicos.", flush=True)
