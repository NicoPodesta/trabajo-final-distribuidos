# Scripts de validación, caos y performance

Herramientas para ejecutar el notebook de referencia, comparar resultados, simular fallas con `SIGKILL` y medir performance contra la entrega de Escalabilidad. El notebook corre dentro de un contenedor Docker, así que no hace falta instalar librerías de Python en el host.

Requisitos: Docker, Docker Compose y `python3` (solo biblioteca estándar).

## Qué hay

| Archivo | Para qué sirve |
|---|---|
| `Dockerfile` | Imagen con Python, pandas, pyarrow, NLTK (con las stopwords incluidas) y Jupyter (`wiki-notebook`). Se construye sola la primera vez |
| `analisis_cliente.ipynb` | Notebook de referencia del enunciado con parámetro `CLIENT` (0, 1 o 2) |
| `notebook.sh` | Abre Jupyter o ejecuta el notebook en lote para uno o los tres clientes |
| `comparar.py` | Compara las salidas del sistema (`output/`) con las del notebook (`output_notebook/`), cliente por cliente |
| `simular_fallas.py` | Simulador de fallas (*Chaos Monkey*) que mata contenedores con `SIGKILL` durante la ejecución |
| `performance.py` | Compara tiempos de ejecución y tasa de éxito de Q2 entre `tp-escalabilidad` y `tolerancia` |

## Validación contra el notebook

**1. Correr el sistema.** Desde `golang/`, `make switch` y `make up` (ver el [README principal](../README.md)). Los resultados quedan en `output/client_N/`.

**2. Correr el notebook de referencia.** Hay dos maneras:

```bash
scripts/notebook.sh              # abre Jupyter para ejecutar a mano
scripts/notebook.sh --todos      # ejecuta los tres clientes en lote, sin navegador
scripts/notebook.sh --cliente 1  # ejecuta solo un cliente
```

- *A mano:* el script imprime una URL con token. Abrila en el navegador, abrí `analisis_cliente.ipynb`, configurá `CLIENT` (primera celda) y ejecutá *Kernel → Restart Kernel and Run All Cells*. Para cerrar, `Ctrl+C` en la terminal.
- *En lote:* ejecuta de corrido y muestra el progreso.

En ambos casos las salidas quedan en `output_notebook/client_N/` (`q1.csv` a `q5.csv` y `q5_average.txt`; en lote también `executed.ipynb`). El notebook abierto en Jupyter es una copia temporal y no modifica el archivo del repositorio.

**3. Comparar resultados:**

```bash
python3 scripts/comparar.py
```

Compara `output/` contra `output_notebook/` para los clientes `0`, `1` y `2` y sale con código `1` si encuentra diferencias. Opciones:

```bash
python3 scripts/comparar.py --clientes 1                                    # solo un cliente
python3 scripts/comparar.py --sistema otra/carpeta --notebook otra/carpeta  # carpetas alternativas
```

### Cómo leer el resultado de `comparar.py`

```text
client_0  Q1  OK      10114 filas
client_0  Q2  OK      446/447 descargadas verificadas (99.8%), 1 fallidas; causas: http_404=1
```

| Estado | Significa |
|---|---|
| `OK` | Mismos resultados que el notebook. En Q2, todas las filas esperadas tienen resultado terminal válido (sin faltantes, extras ni inválidas), detallando descargadas, fallidas y causas |
| `EMPATE` | Solo Q4: mismas palabras por encima del corte; cambia cuáles de las empatadas en el último puesto entran al top 20 (no es un error) |
| `DIFF` | Los resultados no coinciden, falta/sobra una fila o una fila de Q2 es inconsistente (archivo faltante/vacío o campos inválidos) |
| `FALTA` | No existe uno de los archivos (se muestra la ruta) |
| `ERROR` | Un archivo no se pudo leer |

Q1, Q3 y Q5 se comparan como conjuntos de filas, sin importar el orden. Q4 compara el top 20.

Para Q2, `q2_results.csv` usa:

```text
image_id,name,url,file,status,error_kind
```

- `downloaded`: `file` apunta a un archivo regular existente de tamaño > 0 y `error_kind` va vacío.
- `failed`: conserva `image_id`, deja `file` vacío y registra una causa estable (`http_404`, `http_429`, `request_error`, `retry_budget_exhausted`, etc.).
- Los CSV históricos de cuatro columnas (de la entrega anterior) siguen siendo legibles: se infiere el estado a partir de `file` y la causa se reporta como `legacy_unknown`.

## Simulador de fallas (Chaos Monkey)

`scripts/simular_fallas.py` inyecta caídas abruptas con `SIGKILL` (`docker kill`) sobre contenedores levantados por `golang/docker-compose.yaml`.

Protecciones automáticas del simulador:
- Nunca mata a `rabbitmq`.
- Nunca mata clientes ni Gateways, salvo en el escenario `client-gateway`.
- Siempre deja a salvo a un monitor que **no** es el líder Bully actual, garantizando que el líder pueda caer y disparar elecciones sin dejar al clúster sin monitores.

### Escenarios disponibles

```bash
# Caídas aleatorias cada 5 s sobre workers, Load Balancers y monitores (default)
python3 scripts/simular_fallas.py
python3 scripts/simular_fallas.py --scenario random --interval 10

# Concentrar caídas solo en monitores (para probar elecciones Bully) o en ciertas etapas
python3 scripts/simular_fallas.py --scenario random --only monitor_
python3 scripts/simular_fallas.py --scenario random --only q4_,q5_

# Excluir prefijos puntuales
python3 scripts/simular_fallas.py --scenario random --exclude q2_

# Caída masiva simultánea de todos los contenedores elegibles
python3 scripts/simular_fallas.py --scenario catastrophe

# Prueba de corte de cliente (reinicia a los 10 s) y posterior caída de un Gateway activo
python3 scripts/simular_fallas.py --scenario client-gateway
```

Opciones:
- `--scenario {random,client-gateway,catastrophe}`: escenario a ejecutar (default: `random`).
- `--interval`: segundos entre bajas en `random` (default: `5`).
- `--only`: prefijos de servicio a incluir en `random`/`catastrophe`, separados por coma.
- `--exclude`: prefijos extra a excluir en `random`/`catastrophe`, separados por coma.
- `--compose`: ruta al `docker-compose.yaml` (default: `golang/docker-compose.yaml`).

## Comparación de performance

Una vez generado `output_notebook/` sobre exactamente el mismo dataset activo en `input/`, se puede comparar el tiempo punta a punta y la tasa de éxito de Q2 entre el tag `tp-escalabilidad` y la versión actual (`tolerancia`):

```bash
python3 scripts/performance.py --runs 3
python3 scripts/performance.py --runs 3 --notebook output_notebook/grande
```

Ambas versiones corren sin fallas con 3 clientes y 3 réplicas por etapa (en `tolerancia`, además, 3 Load Balancers y 3 Monitores). Entre corridas se bajan los contenedores y se limpian volúmenes y resultados. El cronómetro se detiene apenas finalizan los clientes; la validación de Q2 se hace después para no contaminar la medición.

El resultado se imprime en formato Markdown y se guarda en `output/performance/performance_<fecha>.csv` (una fila por versión y corrida con duración, métricas de Q2 y causas de error).

## Uso del notebook con otros datos

Por defecto `notebook.sh` lee `input/client_N/`. Para leer desde otra carpeta o limitar memoria en datasets grandes:

```bash
TP=/ruta/a/tp_data
INPUT_ROOT=$TP scripts/notebook.sh --cliente 0
INPUT_ROOT=$TP CLIENT_2_DIR=$TP/client_3 scripts/notebook.sh --cliente 2
NOTEBOOK_MEMORY=12g INPUT_ROOT=$TP scripts/notebook.sh --todos
```

### Diferencias del notebook adaptado con el original

- Lee los `.parquet` locales de cada cliente en vez de bajarlos de Kaggle.
- Reemplaza `İ` por `i` y `Σ` por `σ` antes de pasar a minúsculas para coincidir con `strings.ToLower` de Go.
- El top 20 de Q4 desempata por palabra ascendente (igual que el sistema).
- Exporta los resultados de Q1 a Q5 a CSV al final.

### Variables de entorno de `notebook.sh`

| Variable | Por defecto | Para qué |
|---|---|---|
| `INPUT_ROOT` | `input/` | Carpeta con `client_0`, `client_1` y `client_2` |
| `CLIENT_N_DIR` | `$INPUT_ROOT/client_N` | Carpeta de un cliente en particular |
| `PORT` | `8888` | Puerto de Jupyter en `localhost` |
| `NOTEBOOK_MEMORY` | sin límite | Tope de memoria del contenedor (ej. `12g`) |
| `NOTEBOOK_IMAGE` | `wiki-notebook` | Nombre de la imagen Docker |
