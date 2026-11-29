# Decisiones técnicas

## Diferencias entre años

Exploré las primeras 1.000 filas de cada archivo con `exploracion_de_archivos.py`. Los seis CSV usan comas como separador.

### Recorridos

| Aspecto | 2016 | 2019 | 2024 |
| --- | --- | --- | --- |
| CSV dentro del ZIP de recorridos | `recorridos-realizados-2016.csv` | `trips_2019.csv` | `badata_ecobici_recorridos_realizados_2024.csv` |
| Filas | 596.807 | 6.217.004 | 3.559.284 |
| Duración de origen | Intervalo, p. ej. `0 days 00:16:29.000000000` | Segundos, p. ej. `239` | Segundos, p. ej. `568` |
| ID de usuario | Ausente | `id_usuario` | `id_usuario` |

En los tres años, las fechas y horas se expresan como `yyyy-mm-dd hh:mm:ss`.

**Columnas comunes**

- Del viaje, `fecha_origen_recorrido`, `fecha_destino_recorrido` y `duracion_recorrido`.
- Del origen, `id_estacion_origen`, `nombre_estacion_origen`, `long_estacion_origen` y `lat_estacion_origen`.
- Del destino, `id_estacion_destino`, `nombre_estacion_destino`, `long_estacion_destino` y `lat_estacion_destino`.

| Año | Otras columnas |
| --- | --- |
| 2016 | `periodo`, `genero_usuario`, `domicilio_estacion_origen`, `domicilio_estacion_destino` |
| 2019 | `""` (primer encabezado vacío), `Id_recorrido`, `direccion_estacion_origen`, `direccion_estacion_destino`, `id_usuario`, `modelo_bicicleta`, `género` |
| 2024 | `id_recorrido`, `direccion_estacion_origen`, `direccion_estacion_destino`, `id_usuario`, `modelo_bicicleta`, `genero` |

### Usuarios

Los tres archivos de usuarios son CSV directos. Comparten las columnas `genero_usuario`, `edad_usuario`, `fecha_alta` y `hora_alta`.

| Aspecto | 2016 | 2019 | 2024 |
| --- | --- | --- | --- |
| Archivo | `usuarios-ecobici-2016.csv` | `usuarios_ecobici_2019.csv` | `usuarios_ecobici_2024.csv` |
| Filas | 39.481 | 83.600 | 197.077 |
| ID de usuario | `id_usuario` | `ID_usuario` | `id_usuario` |
| Fecha y hora de alta | `dd-mm-yy` y `h:mm:ss AM/PM` | `yyyy-mm-dd` y `hh:mm:ss` | `yyyy-mm-dd` y `hh:mm:ss` |
| Duración del viaje | No aplica | No aplica | No aplica |

## Mapeo de columnas en Silver

En viajes y usuarios, completé `anio_fuente` con el año del archivo.

### Viajes

| Columna en Silver | Origen |
| --- | --- |
| `id_viaje` | Año y número de fila en 2016, `Id_recorrido` en 2019 e `id_recorrido` en 2024 |
| `fecha_hora_inicio` | `fecha_origen_recorrido` |
| `fecha_hora_fin` | `fecha_destino_recorrido` |
| `duracion_seg` | Diferencia entre fin e inicio en 2016, `duracion_recorrido` en 2019 y 2024 |
| `id_estacion_origen` y `id_estacion_destino` | Columnas del mismo nombre. En 2019 quité el sufijo `BAEcobici` para convertir los IDs a enteros. |
| `nombre_estacion_origen` y `nombre_estacion_destino` | Columnas del mismo nombre |
| `id_usuario` | Nulo en 2016, `id_usuario` en 2019 y 2024 |

### Usuarios

| Columna en Silver | Origen |
| --- | --- |
| `id_usuario` | `ID_usuario` en 2019 e `id_usuario` en 2016 y 2024 |
| `genero` | `genero_usuario` |
| `edad` | `edad_usuario` |
| `fecha_alta` | `fecha_alta` + `hora_alta`, con los formatos de la tabla de usuarios |

## Mapeo de valores de género

| Año | Valor en Bronze | Filas en Bronze | Valor en Silver |
| --- | --- | ---: | --- |
| 2016 | `F` | 17.784 | `F` |
| 2016 | `M` | 21.697 | `M` |
| 2019 | `FEMALE` | 24.285 | `F` |
| 2019 | `MALE` | 41.107 | `M` |
| 2019 | `OTHER` | 17.351 | `OTRO` |
| 2019 | Vacío | 857 | `DESCONOCIDO` |
| 2024 | `FEMALE` | 79.310 | `F` |
| 2024 | `MALE` | 88.655 | `M` |
| 2024 | `OTHER` | 29.112 | `OTRO` |

También convertí `FEMENINO` a `F`, `MASCULINO` a `M` y `OTRO` y `X` a `OTRO`. Los valores nulos o sin equivalencia quedaron como `DESCONOCIDO`.

## Decisiones por capa

### Preparación

- Separé la exploración de `main.py` para poder consultarla sin ejecutar el pipeline.
- Con `iniciar.py` extraigo solo los insumos faltantes del ZIP de distribución. Conservo los archivos locales y dejo los ZIP de recorridos listos para Bronze.
- Agregué `limpiar.py` para borrar los insumos recuperables y las tablas Parquet. Conservo los cinco CSV porque forman parte de la entrega. Antes de borrar los insumos, el script los coteja con `docs/DatosEcobici.zip`, que queda disponible para recuperarlos.

### Capa Bronze

- Usé PyArrow para escribir Parquet por bloques. Leí el encabezado literal del CSV y lo apliqué por posición a cada bloque para conservar el primer nombre vacío de `trips_2019.csv`.
- Escribí cada Parquet en un temporal de la partición para reemplazar la salida anterior solo al terminar.
- Con `compression="zip"`, la versión de pandas que usé descomprime en memoria el CSV de un ZIP de una sola entrada antes de leerlo por bloques.

### Capa Silver

- Asigné los IDs de viaje de 2016 antes de los controles de calidad para que cada fila conserve el mismo ID al volver a procesar el archivo, por ejemplo `2016-1`.
- Quité espacios externos de los IDs de viaje y usuario y los mantuve como texto para preservar los ceros iniciales. Dejé nulos los IDs vacíos de usuario y los códigos de estación que no pude convertir a enteros. Si falta un ID de viaje de 2019 o 2024, el proceso avisa con un error para revisar Bronze.
- Quité las comas de miles de las duraciones de 2019, como en `2,814`, y dejé nulos los valores que no pude convertir a enteros válidos para evitar redondeos. En 2016, el cálculo con las fechas de inicio y fin difiere del intervalo publicado en 503.071 viajes con ambas fechas válidas.
- Conservé los usuarios con edad menor de 16 o mayor de 90 y dejé su edad nula. Para deduplicar, prioricé la fecha de alta válida más reciente. Ante un empate o si faltan ambas fechas, elegí el archivo del año más reciente y luego su primera fila.
- Procesé los viajes en bloques de 100.000 filas para limitar la memoria. Recorrí los años en orden ascendente y guardé los IDs vistos para detectar duplicados entre bloques y años.
- Guardé un `data.parquet` por tabla. Validé las tres salidas temporales de Silver y las cuatro de Gold antes de reemplazar las definitivas de cada capa.

#### Estaciones entre años

Conservé el ID de estación para mantener la relación con la fuente. Para comparar los IDs de origen y destino en Bronze, omití prefijos de presentación como `002 -` y usé pares válidos de latitud y longitud.

| Años | IDs compartidos | IDs con nombres distintos |
| --- | ---: | ---: |
| 2016 y 2019 | 96 | 33 |
| 2016 y 2024 | 69 | 25 |
| 2019 y 2024 | 281 | 6 |

- El ID `2` figura como `RETIRO` en 2016 y `002 - RETIRO I` en 2019 y 2024, con coordenadas muy cercanas.
- El ID `98` pasó de `MORENO` en 2016 (`-34.611714, -58.378122`) a `037- CLAUDIA PÍA BRAUDRACCO` en 2019 (`-34.608164, -58.377900`).
- El ID `264` pasó de `283 - CNEL. JUAN CRUZ CZETZ` en 2019 a `283 - BALBIN II` en 2024, ambos en `-34.555931, -58.481232`.

### Capa Gold

- Armé un calendario continuo entre el primer y el último día con viajes válidos para incluir los días de los años sin archivos.
- Leí los viajes en bloques de 100.000. En la primera pasada reuní las fechas extremas y las apariciones de cada estación para armar las dimensiones en memoria. En la segunda guardé los viajes y validé sus referencias.
- Si un ID de estación tiene dos nombres en el año más reciente, elijo el primero en orden alfabético para que el resultado sea reproducible. En estos datos no hubo empates.
- Conservé los IDs de usuario tal como llegan de Silver y reutilicé el mismo índice de `dim_usuario` para el cruce textual exacto en cada bloque.

| Año | Viajes válidos sin ID de usuario | Viajes válidos con ID sin coincidencia |
| --- | ---: | ---: |
| 2016 | 503.252 | 0 |
| 2019 | 0 | 6.207.851 |
| 2024 | 0 | 3.555.217 |
| Total | 503.252 | 9.763.068 |

En 2019 aparecen IDs como `6243BAEcobici` y en 2024 como `992557.0`. Los de `dim_usuario` contienen solo dígitos. El cruce exacto dio cero coincidencias. Mantuve ese criterio porque quitar los sufijos produce coincidencias de texto y la auditoría no encontró evidencia de que correspondan a la misma persona.

### Reportes

- Leí las columnas necesarias de Gold en bloques de 100.000 viajes para limitar la memoria de los cuatro primeros reportes. Para los circulares usé `es_circular` de Gold para mantener la misma definición.
- Mostré solo meses con viajes registrados. Dejé fuera enero de 2019 porque mostrar un cero podría sugerir que hubo cobertura ese mes.
- Armé el ranking por ID de origen para distinguir estaciones con el mismo nombre. Desempaté por menor ID y mostré el último nombre guardado en Gold, también para los años anteriores.
- Conté solo los viajes con usuario asociado y duración disponible para que el conteo y el promedio usen los mismos viajes. Por el resultado del cruce de Gold, el CSV demográfico quedó solo con los encabezados.
- Comparé el total de los metadatos de Bronze con la suma de Silver y cuarentena por `anio_fuente`. Si Bronze tiene cero filas, dejé el porcentaje vacío.
- Guardé los CSV en UTF-8, con coma y punto decimal sin separador de miles, para facilitar su lectura con pandas. Usé un decimal para duración y viajes circulares y dos para el porcentaje de cuarentena.
- Escribí los cinco CSV en una carpeta temporal para conservar los anteriores si fallaba la generación. Después reemplacé los archivos de a uno.

#### Ranking entre años

En el top 10 encontré cinco IDs en común entre 2016 y 2019 y cinco entre 2019 y 2024. En 2016 lideró `009 - PARQUE LAS HERAS` con 19.754 viajes. En 2019 y 2024 lideró `147 - CONSTITUCIÓN` con 86.798 y 38.213, respectivamente. Comparé por ID, que puede haber cambiado de nombre o haberse reutilizado.
