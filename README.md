# Pipeline Ecobici

## Entorno

El proyecto usa Python 3.13.5. Desde la raíz del proyecto, creá y activá el
entorno virtual e instalá pandas y PyArrow desde `requirements.txt`.

```bash
python3 -m venv .env
source .env/bin/activate
python -m pip install -r requirements.txt
```

## Datos de entrada

Guardá el ZIP de distribución, aportado por separado, en
`docs/DatosEcobici.zip`. Creá la carpeta `docs/` si hace falta. Desde la raíz
del proyecto, ejecutá este comando para preparar `data/raw/`.

```bash
python iniciar.py
```

El script copia solo los insumos que falten y conserva comprimidos los ZIP de
recorridos. Si ya tenés los archivos por separado, ponelos directamente en
`data/raw/` con estos nombres exactos.

- `recorridos-realizados-2016.zip`
- `recorridos-realizados-2019.zip`
- `recorridos-realizados-2024.zip`
- `usuarios-ecobici-2016.csv`
- `usuarios_ecobici_2019.csv`
- `usuarios_ecobici_2024.csv`

## Ejecución

Con los seis insumos en `data/raw/`, ejecutá `python main.py` desde la raíz.
El programa ejecuta Bronze, Silver, Gold y los reportes en ese orden. Bronze
guarda un Parquet por año y tipo de archivo en
`data/bronze/{recorridos,usuarios}/anio=YYYY/data.parquet`.

Silver reúne los datos de los tres años en estos archivos:

- `data/silver/viajes/data.parquet`
- `data/silver/viajes_cuarentena/data.parquet`
- `data/silver/usuarios/data.parquet`

Gold guarda `dim_fecha`, `dim_estacion`, `dim_usuario` y `fact_viajes` en
`data/gold/<tabla>/data.parquet`. Los cinco reportes quedan en `data/gold/reportes/`.

Para repetir la exploración opcional de la Tarea 1, ejecutá
`python exploracion_de_archivos.py`. El script lee directamente
`docs/DatosEcobici.zip`.

### Verificación manual de Bronze

1. Ejecutá `python main.py` y compará los totales que imprime con los de las
   tablas de la Tarea 1 en `DECISIONES.md`.
2. Abrí cada Parquet y revisá que conserve las columnas de origen más
   `_archivo_origen`, `_fecha_ingesta` y `_anio`. Desde una consola Python,
   podés consultar las columnas y el total sin cargar todas las filas.

   ```python
   from pyarrow.parquet import ParquetFile

   archivo = ParquetFile("data/bronze/recorridos/anio=2016/data.parquet")
   print(archivo.schema_arrow.names)
   print(archivo.metadata.num_rows)
   ```

3. Ejecutá `python main.py` de nuevo. Confirmá que haya un solo `data.parquet`
   por partición y que los seis totales sigan iguales. `_fecha_ingesta` se
   actualiza en cada corrida.

### Verificación de Silver

1. En la salida de `python main.py`, revisá que, para cada año, la suma de
   viajes válidos y en cuarentena coincida con el total de viajes de Bronze.
   Al final aparece el total de usuarios únicos.
2. Para revisar los motivos de rechazo por año, usá pandas desde la raíz
   del proyecto.

   ```python
   import pandas as pd

   cuarentena = pd.read_parquet("data/silver/viajes_cuarentena/data.parquet")
   print(cuarentena.groupby(["anio_fuente", "motivo"]).size())
   ```

3. Para consultar los nombres de columnas y el total de filas de cualquier
   salida de Silver, usá el mismo ejemplo con `ParquetFile` de la sección anterior
   y cambiá la ruta al archivo que quieras revisar.

### Verificación de Gold

1. Ejecutá `python main.py` y revisá el resumen de Gold. Con los datos
   actuales, deben aparecer 3288 fechas, 532 estaciones, 314927 usuarios y
   10266320 viajes. Durante la ejecución se comprueba que las claves de las
   dimensiones sean únicas y que cada viaje tenga una fecha y dos IDs de
   estación presentes en sus dimensiones.
2. Para comprobar el total de viajes desde una consola Python, compará los
   conteos de ambos Parquet sin cargarlos en memoria.

   ```python
   from pyarrow.parquet import ParquetFile

   silver = ParquetFile("data/silver/viajes/data.parquet").metadata.num_rows
   gold = ParquetFile("data/gold/fact_viajes/data.parquet").metadata.num_rows
   print(silver, gold, silver == gold)
   ```

3. Compará los viajes sin ID de usuario y los viajes con ID sin coincidencia
   que imprime el programa con los conteos de `DECISIONES.md`.

### Verificación de los reportes

1. Ejecutá `python main.py` y comprobá que se generen estos cinco archivos en
   `data/gold/reportes/`.

   | Archivo | Qué revisar con los datos actuales |
   | --- | --- |
   | `viajes_por_mes.csv` | Hay 35 filas de datos y sus conteos suman 10266320 viajes. |
   | `top10_estaciones_por_anio.csv` | Hay diez puestos ordenados por cantidad de viajes iniciados en cada año. |
   | `duracion_por_rango_y_genero.csv` | Tiene los encabezados. El cruce por ID de usuario da cero coincidencias. |
   | `viajes_circulares.csv` | Los totales anuales coinciden con el reporte mensual. El porcentaje es la cantidad de viajes circulares sobre el total anual. |
   | `calidad_por_anio.csv` | Las filas de Bronze son iguales a las de Silver más las de cuarentena en cada año. |

2. Abrí los CSV en VS Code. Los campos están separados por comas y los decimales
   usan punto.

## Entrega final

La entrega incluye el código fuente, `iniciar.py`, el script de exploración,
este README, `DECISIONES.md`, `requirements.txt` y los cinco CSV de
`data/gold/reportes/`.

Excluí `docs/DatosEcobici.zip`, el entorno `.env/`, los archivos de
`data/raw/`, las salidas de `data/bronze/` y `data/silver/`, y las tablas de
`data/gold/` en formato Parquet.

Para limpiar la copia local, ejecutá `python limpiar.py`. El script borra las
tablas Parquet y los insumos que puede recuperar de `docs/DatosEcobici.zip`.
Conserva los cinco CSV de `data/gold/reportes/` para la entrega.
