# Trabajo-Final-Distribuidos

Sistemas Distribuidos (75.74) — FIUBA

## Ejecución local

Los datos de entrada de cada cliente se ubican en `input/client_N/` (archivos `.parquet`) y sus resultados se generan en `output/client_N/`.

### 1. Selección de escenarios con `make switch`

Desde el directorio `golang/` se puede seleccionar interactivamente entre cuatro escenarios predefinidos:

```bash
cd golang
make switch
```

Los escenarios configurados corresponden a:

- **Escenario 1**: Mínimo (1 cliente, 1 réplica de cada servicio).
- **Escenario 2**: 1 cliente, 3 réplicas en cada etapa del pipeline.
- **Escenario 3**: 2 clientes concurrentes, 3 réplicas en cada etapa del pipeline.
- **Escenario 4**: 3 clientes concurrentes, 3 réplicas en cada etapa del pipeline (incluye 3 Joins particionados en Q3).

### 2. Generación manual de `docker-compose.yaml` (opcional)

El archivo `docker-compose.yaml` es generado por el script `generar-compose.sh`, que permite personalizar la cantidad exacta de réplicas por servicio:

```bash
./generar-compose.sh <archivo-salida> [clientes] [gateways] [tokenizers] [q4-wordcounters] [q5-avgpartials] [q5-filters] [q1-filters] [q2-filters] [q2-fetchers] [q3-joins]
```

Por ejemplo, con 2 clientes y 3 réplicas en cada servicio:

```bash
./generar-compose.sh golang/docker-compose.yaml 2 3 3 3 3 3 3 3 3 3
```

### 3. Ejecución y control del clúster

Para compilar, iniciar los contenedores y seguir los logs:

```bash
cd golang
make up
```

Para detener los servicios ordenadamente:

```bash
make down
```

Para consultar los logs de todos los servicios:

```bash
make logs
```

## Decisiones - estado actual

### Ejecución

- Ejecucion con cantidades configurables de clientes, gateways, tokenizers, contadores de Q4, Avg Partial y Filter de Q5 filtros de Q1 y Q2, Fetchers de Q2 y Joins de Q3. Un load balancer, el Merger de Q4 y el Aggregator de Q5.
- Prefetch por componente sobre la cola que consume: `TOKENIZER_PREFETCH`, `Q3_JOIN_PREFETCH`, `Q4_WORD_COUNTER_PREFETCH`, `Q5_AVG_PARTIAL_PREFETCH` y `Q5_FILTER_PREFETCH` (20 en el compose generado, 1 si falta), `RESULTS_PREFETCH` del Gateway (100 por defecto), además de `Q1_PREFETCH`, `Q2_PREFETCH` y `Q2_MAX_PENDING_REQUESTS`. El Merger de Q4, el Aggregator de Q5 y los exchanges de control quedan en 1: reciben pocos mensajes.
- El middleware procesa los mensajes de una cola de a uno y hace ACK de cada uno al terminarlo, así que un prefetch mayor no agrega concurrencia dentro de la réplica: RabbitMQ le adelanta mensajes y la réplica no espera la entrega del siguiente. El orden de cada cola se conserva, así que el cierre no cambia.

### Cliente

- El cliente obtiene del Load Balancer la dirección del Gateway y se conecta directamente a él.
- El cliente lee .parquet de a hasta 100 rows y envía los artículos en batches (`ArticleBatch`) por TCP al Gateway, esperando un ACK por batch.
- Cliente envia articulos y recibe resultados concurrentemente por TCP (full duplex).
- El cliente envía un ACK por cada resultado recibido y escrito, o por cada chunk de Q2 procesado. Gateway espera ese ACK antes de enviar el siguiente resultado o chunk.
- Al terminar de enviar los archivos, manda `EndOfRecords` y espera su ACK. Sigue recibiendo resultados hasta el `EndOfRecords` del Gateway.

### Load Balancer

- Load balancer asigna gateways a clientes por Round-Robin y devuelve la dirección del Gateway asignado.

### Gateway / Collector / Parser

- Gateway soporta multicliente. El Handler de conexión TCP, el Collector de resultados y la lógica de proyección de batches residen en el mismo proceso.
- Cada conexión recibe un `client_id` formado por el ID del Gateway y una secuencia local. Identifica la sesión para devolver los resultados al cliente correspondiente. Las sesiones se mantienen en memoria.
- Gateway proyecta cada batch hacia las colas de RabbitMQ (`article_dates`, `article_sections`, `abstracts`) en un único mensaje por cola conteniendo el batch completo.
- Gateway proyecta en las queues: `article_dates` (language, url, date_modified) hacia Q1, `article_sections` (language, name, url, date_modified, image, sections) hacia Q2 y `abstracts` (language, url, date_modified, abstract) hacia el Tokenizer.
- El ACK de cada batch se envía después de publicar sus proyecciones en las tres colas.
- Protocolo interno tipado con enums (`MsgData`, `MsgEOF`, `MsgChunk`): los batches sin coincidencias no se confunden con el fin de transmisión.
- Cola única por Gateway `results_<gatewayID>`: los mensajes incluyen un header con `type`, `client_id` y `query_id`. Collector los reenvía por el socket de la sesión correspondiente.
- Las cinco consultas usan `common/resultpublisher` para publicar resultados; Q3 a Q5 también publican EOF, reutilizando conexiones por Gateway.
- Gateway espera el cierre de cada consulta (configurable con `EXPECTED_QUERIES`) antes de enviar el `EndOfRecords` final al cliente y cerrar la sesión. Q1 y Q5 cierran por `batch_id`, Q2 por manifiestos y `request_id`, y Q3 y Q4 por EOF.
- En Q2 el Gateway espera un manifiesto por cada `batch_id` de 1 a `T` y el resultado terminal de todos los `request_id` declarados. Valida los duplicados y cierra también cuando todos los manifiestos están vacíos.

### Tokenizer

- Consume batches de `abstracts` desde una cola compartida entre sus réplicas.
- Convierte el texto a minúsculas y elimina stopwords y tokens compuestos solo por números.
- Con `İ` (I turca con punto) `strings.ToLower` de Go da `i`, mientras que `lower()` de Python da `i` más un punto combinante y la palabra se parte en dos (`İdris` pasa a `i` y `dris`). Se conserva el comportamiento de Go. Se modifica el notebook se reemplaza `İ` por `i` antes de pasar a minúsculas.
- Con la `Σ` griega mayúscula pasa algo parecido: `lower()` de Python aplica la regla del sigma final y da `ς` al final de palabra (`ΕΛΛΑΣ` pasa a `ελλας`), mientras que `strings.ToLower` de Go siempre da `σ` (`ελλασ`). Una `ς` que ya viene en minúscula queda igual en los dos. Se conserva el comportamiento de Go y para comparar contra el notebook se reemplaza `Σ` por `σ` antes de pasar a minúsculas. Afecta a unas pocas palabras de Q3 por cada cientos de miles.
- Usa las mismas listas de stopwords de NLTK que el notebook, incluidas en `tokenizer/text/stopwords.go` para mantener el mismo criterio de filtrado.
- Para Q3 publica los pares `(word, language)` sin repetirlos dentro del batch, y los reparte entre las colas `vocabulary_<k>` con `fnv32a(palabra) % Q3_JOIN_AMOUNT`.
- Para Q4 cuenta en cuántos abstracts del batch aparece cada palabra. Cada abstract aporta como máximo 1 por palabra.
- Para Q5 publica la cantidad de palabras de cada artículo, separando históricos hasta 2020 inclusive y posteriores a 2020. Omite los abstracts vacíos. Por cada batch envía **siempre un mensaje** a `historical_counts` y otro a `recent_articles`, vacío si el batch no tiene históricos o recientes, para que el total de mensajes de cada cola sea el de batches.
- La coordinación de EOF usa el protocolo de conteo (ver "Coordinación distribuida de EOF"). La réplica que recibe el EOF del Gateway, con `total_batches`, coordina; las demás reportan cuántos batches procesaron y publicaron. Cuando la suma coincide con el total, cada réplica publica sus EOF. Antes de consumir datos espera a que todas las réplicas estén suscriptas a `tokenizer_control`.
- Hacia `vocabulary_<k>` y `word_counts_<k>` cada réplica publica su propio EOF (llegan tantos como Tokenizers). Hacia `historical_counts` y `recent_articles` publica un solo EOF, el de la réplica coordinadora, con `total_batches`.

### Q1

- Selecciona artículos en inglés modificados hasta 2020 inclusive, usando la fecha en UTC. Devuelve la URL y la fecha, sin eliminar repetidos.
- Los filtros comparten una cola: cada batch lo procesa una réplica. Los escenarios con réplicas usan tres filtros.
- El Gateway asigna un `batch_id` consecutivo a cada batch de la sesión. Al recibir `EndOfRecords` registra el total `T`; Q1 no usa EOF para cerrar.
- Cada filtro publica un `MsgData` con el mismo `batch_id`, incluso si no hay coincidencias. Usa publisher confirms y confirma la entrada recién después de que RabbitMQ confirma la salida.
- Si un filtro cae antes de confirmar la entrada, RabbitMQ reencola el batch y cualquier filtro disponible puede procesarlo.
- El Gateway completa el `batch_id` después de entregar sus resultados y recibir sus ACKs; si está vacío lo completa directamente. Los batches ya completados se confirman y descartan.
- Q1 termina cuando el Gateway reunió exactamente los `batch_id` de 1 a `T`. Esto también permite cerrar entradas vacías.
- Cada filtro expone un healthcheck UDP. El monitor líder reinicia con Docker los filtros que dejan de responder.
- La recuperación cubre la caída de un filtro mientras siguen vivos el cliente y el Gateway: RabbitMQ reentrega los batches sin confirmar y no se agrega un WAL de batches en Q1.
- Si la sesión termina o se aborta, el Gateway publica `COMPLETE` o `ABORT` a todas las réplicas. Cada filtro conserva durante una hora un tombstone persistente del `client_id` y confirma sin publicar los batches tardíos de esa sesión.
- Las colas de control se declaran antes de recuperar sesiones del Gateway, por lo que el control puede esperar a un filtro caído. No sobreviven a una caída de RabbitMQ porque actualmente no son durables.
- Si cae el cliente o el Gateway, una reconexión inicia una sesión nueva desde cero con otro `client_id`.

### Q2

#### Filtros

- Seleccionan artículos modificados hasta 2020 inclusive, con una sección de biografía en inglés o francés. Ignoran mayúsculas y espacios en los extremos de la sección; omiten artículos sin referencia de imagen.
- Comparten la cola `article_sections`: cada batch lo procesa una réplica. El `batch_id` asignado por el Gateway se conserva ante una reentrega.
- Por cada coincidencia generan un `request_id` estable con formato `<batch_id>:<indice>`. El hash de `(client_id, request_id)` fija el fetcher y su cola durante toda la ejecución, por lo que una reentrega conserva el destino.
- Después de cada batch publican un manifiesto con su `batch_id` y todos sus `request_id`, incluso si la lista está vacía.
- Los pedidos y el manifiesto usan publisher confirms. El filtro confirma el batch de entrada recién después de que RabbitMQ confirmó todas esas publicaciones. Los EOF antiguos se aceptan y descartan solamente por compatibilidad.

#### Fetchers y cierre por manifiestos

- Cada fetcher consume únicamente su cola fija. Tiene un receptor de pedidos, varios descargadores y un único publicador trabajando concurrentemente.
- El receptor registra cada imagen pendiente antes de entregarla a los descargadores. El límite de mensajes sin confirmar es `Q2_MAX_PENDING_REQUESTS`, cuatro por defecto; evita acumular pedidos sin límite, pero no limita los bytes en disco.
- Cada pedido termina con el último chunk de la imagen o con una fila de fallo si falló el origen. Ambos resultados conservan el `request_id`; el fallo agrega una categoría estable y Q2 no publica EOF.
- Al recibir `EndOfRecords`, el Gateway conoce el total `T`. Q2 termina cuando reunió los manifiestos de 1 a `T` y completó exactamente todos los `request_id` declarados. Los resultados y manifiestos repetidos se validan y descartan.

#### Descargadores y publicación

- Cada fetcher usa un descargador por defecto, configurable. Toma pedidos de un canal compartido, mientras el publicador puede enviar otra imagen. Con tres réplicas de Q2, el despliegue estándar realiza como máximo tres descargas HTTP simultáneas y reparte uniformemente hasta 60 inicios por minuto entre los fetchers.
- Descargan a un archivo parcial y lo renombran al completarlo. El publicador recibe la ruta y los metadatos; las imágenes no se pasan completas por memoria.
- El publicador envía fragmentos de hasta 64 KiB, registra la salida confirmada en el WAL, confirma el pedido y borra la imagen local. Esa confirmación indica publicación en RabbitMQ, no que el cliente ya la guardó.
- Cada descarga tiene un presupuesto total de cinco segundos y hasta tres reintentos. Solo se reintentan errores transitorios de red, HTTP 408 y HTTP 429; los 404 y 5xx no se reintentan.
- Si falla el origen, se publican `request_id`, nombre, URL y una causa estable (`http_404`, `http_429`, `request_error`, etc.). El warning del fetcher incluye `errorKind`; los errores internos detienen el fetcher, limpian temporales y rechazan el trabajo pendiente.
- El cliente guarda los fragmentos en un archivo parcial y lo convierte en imagen completa al recibir el último. `q2_results.csv` agrega `status` y `error_kind`: un éxito usa `downloaded` y su ruta; un fallo usa `failed`, deja `file` vacío y conserva la causa. Al cerrar elimina las incompletas y avisa si el EOF final llegó con imágenes pendientes.

##### Prueba opcional con Wikimedia Enterprise

Enterprise está desactivado por defecto. Para probarlo sin guardar el access token en el repositorio ni escribirlo en el historial de la terminal, se lo carga interactivamente en una variable de entorno:

```bash
cd golang
read -rsp "Wikimedia Enterprise access token: " WIKIMEDIA_ENTERPRISE_ACCESS_TOKEN; echo
export WIKIMEDIA_ENTERPRISE_ACCESS_TOKEN
export WIKIMEDIA_ENTERPRISE_ENABLED=true
make up
```

Compose copia `WIKIMEDIA_ENTERPRISE_ACCESS_TOKEN` al entorno de los tres fetchers. El proceso la lee al iniciar y la usa solamente en el header `Authorization` de Wikimedia Enterprise. Al terminar la ejecución se baja el clúster y se eliminan las variables de la terminal:

```bash
make down
unset WIKIMEDIA_ENTERPRISE_ACCESS_TOKEN WIKIMEDIA_ENTERPRISE_ENABLED
```

Sin `WIKIMEDIA_ENTERPRISE_ENABLED=true`, Enterprise permanece apagado y el token no es obligatorio. Si se lo activa sin definir `WIKIMEDIA_ENTERPRISE_ACCESS_TOKEN`, los fetchers fallan al iniciar con un error de configuración. Esta activación no modifica `Q2_DOWNLOAD_WORKERS`: el escenario estándar sigue usando tres fetchers con un descargador cada uno.

La variable evita guardar la credencial en el repositorio, pero un usuario con acceso a Docker puede verla mediante `docker inspect` o `docker compose config`. Por eso no debe escribirse directamente en un comando, agregarse a `docker-compose.yaml`, guardarse en un `.env` versionado ni imprimirse en logs.

#### Recuperación ante caídas

- Los filtros y fetchers exponen un healthcheck UDP. El monitor líder reinicia con Docker los que dejan de responder.
- Si cae un filtro antes de confirmar la entrada, RabbitMQ reencola el batch y cualquier filtro disponible puede reprocesarlo. El `request_id` estable y el shard fijo conservan el destino de cada pedido; el Gateway y el fetcher descartan las salidas ya completadas.
- Si cae un fetcher, RabbitMQ reencola los pedidos sin confirmar en su cola fija y el monitor reinicia esa misma réplica. Otro fetcher no toma ese shard: se conserva el destino a cambio de esperar su reinicio.
- En el reinicio del mismo contenedor, una imagen completa en cache evita repetir el GET y el WAL evita republicar una salida ya confirmada si solo se perdió el ACK de entrada. Una descarga parcial se repite desde cero.
- Al terminar o abortar una sesión, cada fetcher conserva durante una hora un tombstone del `client_id`, cancela su trabajo, espera cualquier confirm en vuelo y elimina su WAL, deduplicación y archivos de imagen conocidos.
- Esta recuperación cubre caídas de filtros y fetchers dentro de la misma ejecución, mientras siguen vivos el cliente y el Gateway. Si cae el cliente o el Gateway se inicia una sesión nueva desde cero; si se recrea el contenedor del fetcher se pierde su cache y WAL.

### Q3

#### Tokenizers y reparto de palabras

- Busca palabras que aparezcan en abstracts en inglés y en francés para un mismo cliente, sin filtrar por fecha.
- Los tokenizers procesan los abstracts y envían las palabras junto con su idioma. Dentro de cada batch eliminan los pares repetidos de palabra e idioma.
- Reparten las palabras entre los joins usando un hash de la palabra. Todas las apariciones de una misma palabra van al mismo join, sin importar el idioma ni qué tokenizer las procesó.
- Cada join tiene su propia cola. La cantidad de joins se mantiene fija durante la ejecución para que una palabra no cambie de destino.

#### Joins y publicación

- Cada join consume su cola de forma secuencial y guarda, por cliente y palabra, si apareció en inglés, en francés y si ya fue enviada como resultado.
- Una palabra coincide cuando aparece en ambos idiomas. Pueden llegar en cualquier orden, en el mismo batch o en batches distintos.
- Publica las coincidencias nuevas al terminar cada batch, sin esperar al EOF. Si no hay coincidencias nuevas, no publica datos.
- Evita repetir una palabra dentro del batch y entre batches del mismo cliente. Conserva el vocabulario en memoria hasta terminar la consulta para recordar qué palabras ya publicó.
- Confirma el mensaje después de procesarlo y publicar sus resultados. Ante un mensaje inválido o un error de publicación, lo rechaza con reencolado y detiene el consumo.
- El Gateway envía cada palabra al cliente y espera su confirmación. El cliente guarda las palabras recibidas en el CSV de Q3.

#### Coordinación del EOF

- Los tokenizers coordinan sus batches por conteo. El que recibe el EOF del Gateway reúne los conteos y autoriza el cierre cuando todos reportaron y la suma coincide con el total esperado.
- Cada tokenizer cuenta un batch después de publicar todas sus salidas. Una vez autorizado el cierre, envía su EOF a **todos los joins**, aunque no les haya enviado palabras.
- Cada join espera tantos EOFs como tokenizers haya. No necesita otro coordinador: tiene un único consumidor y cada tokenizer publica sus palabras antes de su EOF por la misma cola.
- Al recibir todos los EOFs, el join publica el suyo y libera el vocabulario del cliente. También cierra si no recibió palabras o no encontró coincidencias.
- El Gateway espera tantos EOFs de Q3 como joins haya. El cliente recibe el EOF final cuando terminan todas las consultas esperadas.
- En Q3 los EOFs se cuentan por cantidad, sin identificar al emisor. Este cierre no tolera EOFs duplicados.

### Q4

- Cuenta en cuántos abstracts aparece cada palabra. Cada abstract aporta como máximo 1 por palabra y los contadores suman los valores preagregados de cada batch.
- Tokenizer reparte las palabras con `fnv32a(palabra) % K` (K = `Q4_WORD_COUNTER_AMOUNT`) entre las colas `word_counts_<k>`. Publica datos solo en las colas con palabras y envía EOF a todas.
- Cada WordCounter mantiene sus conteos por cliente en memoria y espera los EOF de los Tokenizers antes de calcular su top 20 parcial. Tiene una cola propia y un solo consumidor, y el EOF viaja por la misma cola que los datos, así que no necesita coordinador: los Tokenizers solo publican sus EOF después de haber publicado todos sus datos.
- El top se ordena por count descendente y desempata por palabra ascendente. Cada contador publica su top en `partial_top20` y luego un EOF. Si no tiene palabras, publica solamente el EOF.
- TopMerger espera los EOF de los K contadores, selecciona el top 20 global con el mismo criterio y publica los resultados y el EOF de Q4. Si el top está vacío, publica solamente el EOF.

### Q5

- Compara la cantidad de palabras de los artículos posteriores a 2020 con el promedio de los artículos hasta 2020 inclusive, usando el año de modificación en UTC y datos separados por cliente.
- Cuenta las palabras después del filtrado del Tokenizer, incluyendo las repetidas. Omite los abstracts vacíos. Un abstract no vacío que queda sin palabras después del filtrado cuenta como 0.
- Avg Partial consume `historical_counts` y acumula suma de palabras y cantidad de artículos. Varias réplicas compiten por la cola. Recibe un único EOF con `total_batches`, coordina el EOF por conteo con las demás réplicas (`q5_avg_partial_control`) y recién entonces publica su parcial y su EOF en `avg_partials`.
- Avg Aggregator espera los EOF de los parciales y calcula el promedio como entero truncado. Si el cliente no tiene artículos históricos, usa 0. Publica el promedio mediante el exchange `q5_average` hacia los filtros.
- Q5 Filter consume `recent_articles` y guarda los candidatos hasta recibir el promedio. Los guarda en disco: un archivo por cliente (`<client_id>.jsonl`, una línea por artículo) en `Q5_PENDING_DIR/filter_<id>`, con `Q5_PENDING_DIR` obligatoria. Cuando llega el promedio lee el archivo por tandas de 1000 artículos, publica los que superan el promedio y lo borra. Selecciona los artículos cuya cantidad de palabras es estrictamente mayor al promedio y publica `url` y `word_count`.
- Las réplicas del Filter compiten por `recent_articles`, así que cada artículo lo recibe una sola réplica, y el promedio llega a todas por una clave de enrutamiento propia (`q5_filter_<id>`). Recibe un único EOF con `total_batches` y coordina el EOF por conteo con las demás réplicas (`q5_filter_control`).
- Cada réplica publica el EOF de Q5 cuando ya recibió el promedio y la confirmación de la barrera de conteo de los artículos recientes, y libera el estado del cliente. Con varias réplicas el Gateway recibe varios EOF de Q5.

### Coordinación distribuida de EOF (Cierre por conteo)

- Lo usan el Tokenizer, el Avg Partial y el Filter de Q5, con `common/eofcoordinator`. Cada réplica cuenta los batches que procesó y publicó. La réplica que recibe el EOF con `total_batches` coordina: pide los conteos, y cuando la suma coincide con el total y reportaron todas, avisa a todas que emitan su EOF. El protocolo no depende del orden de llegada, evitando que un batch que una réplica tenía en procesamiento quede desfasado tras el EOF.
- El coordinador supone un único EOF con total por cliente. Por eso el Tokenizer publica un solo EOF hacia `historical_counts` y `recent_articles`: si cada réplica del Tokenizer publicara el suyo, varias réplicas del Avg Partial se declararían coordinadoras del mismo cliente y la barrera fallaría.
- Cada componente espera a que todas sus réplicas estén suscriptas al canal de control antes de consumir datos (`WaitReady`). Un mensaje de control que llega a una réplica que todavía no se suscribió se pierde, y la coordinación no llegaría nunca. Si una réplica no arranca, las demás no procesan.
- La cantidad de réplicas queda fija durante la ejecución. El estado permanece en memoria. Se cuentan batches procesados, no distintos: una reentrega por una caída no está soportada.
- Q4 y Q3 no lo necesitan: cada contador de Q4 tiene su cola y un solo consumidor, y cada Join de Q3 tiene su cola y un solo consumidor, así que lo que se publica antes del EOF se procesa antes en ambos.

## Verificación de resultados

El proyecto incluye un entorno automatizado para validar las salidas del sistema distribuido contra el Jupyter Notebook de referencia provisto por la cátedra (`scripts/analisis_cliente.ipynb`).

El notebook corre dentro de un contenedor Docker aislado (`scripts/Dockerfile`), por lo que no es necesario instalar dependencias de Python ni librerías locales en el host.

1. **Ejecutar el notebook de referencia**:

   ```bash
   # Ejecuta el análisis para todos los clientes (0, 1 y 2) en modo batch
   scripts/notebook.sh --todos

   # O para un único cliente:
   scripts/notebook.sh --cliente 1
   ```

   Los resultados de referencia se generan automáticamente en el directorio `output_notebook/client_N/`.

2. **Comparar resultados**:

   ```bash
   python3 scripts/comparar.py
   ```

   El script contrasta las salidas en `output/client_N/` contra `output_notebook/client_N/` para las cinco consultas (Q1 a Q5), validando coincidencia exacta de registros, ordenamiento y completitud. Para más detalles, consultar [scripts/README.md](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/scripts/README.md).

## Documentación de arquitectura y diseño

Para un análisis detallado sobre el diseño del sistema, decisiones de particionado, modelo de concurrencia y el protocolo distribuido de sincronización:

- **[Informe de Arquitectura y Escalabilidad (Informe.md)](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/Informe.md)**
- **Diagramas de diseño** en [`Diagramas/`](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/Diagramas/):
  - [Diagrama de Despliegue UML](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/Diagramas/Despliegue/Despliegue.png)
  - [DAG de Transformación de Datos](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/Diagramas/DAG/tp-disenio-dag.mmd)
  - [Diagramas C4 Model](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/Diagramas/C4Model/)
  - [Diagramas de Robustez de Consultas](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/Diagramas/Robustez/)
  - [Diagramas de Secuencia](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/Diagramas/secuencia/) (difusión de EOF, entrega fragmentada de imágenes y cómputo de promedios)
  - [Diagramas de Actividades](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/Diagramas/actividad/)

1. **Comparar resultados**:

   ```bash
   python3 scripts/comparar.py
   ```

   El script contrasta las salidas en `output/client_N/` contra `output_notebook/client_N/` para las cinco consultas (Q1 a Q5), validando coincidencia exacta de registros, ordenamiento y completitud. Para más detalles, consultar [scripts/README.md](file:///home/nicop/uba/distribuidos/trabajo-final-distribuidos/scripts/README.md).
