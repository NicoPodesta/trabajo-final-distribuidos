# Informe de Arquitectura — Wikipedia Article Analysis

**Materia:** Sistemas Distribuidos I (75.74 / TA050) — TP Tolerancia a Fallas  
**Integrantes:** Arian Jarmolinski, Nicolás Podestá y Gabriel Re

---

## 1. Introducción

Este informe describe la arquitectura del sistema distribuido que desarrollamos para analizar grandes volúmenes de artículos de Wikipedia en inglés y francés. El sistema permite que varios clientes envíen sus datasets en simultáneo y ejecuta cinco consultas en paralelo sobre cada conjunto de datos, y mantiene aislados los resultados de cada cliente. También tolera la caída de cualquiera de sus componentes sin perder ni repetir resultados:

* **Q1 (Artículos históricos en inglés):** URL y fecha de modificación de los artículos en inglés modificados hasta 2020 inclusive.
* **Q2 (Biografías con imagen):** nombre, URL e imagen descargada desde Wikimedia para los artículos hasta 2020 que incluyan una sección *biography* o *biographie*.
* **Q3 (Vocabulario compartido):** palabras distintas que aparecen tanto en abstracts en inglés como en francés.
* **Q4 (Top 20 de palabras):** las 20 palabras más frecuentes en los abstracts (en minúsculas, sin stopwords ni tokens puramente numéricos, contando cada término una única vez por abstract).
* **Q5 (Artículos recientes extensos):** URL y cantidad de palabras del abstract de los artículos desde 2021 que superan el promedio histórico (hasta 2020), aplicando el mismo filtrado de palabras que Q4 (contando repeticiones por abstract).

---

## 2. Vista general, flujo de datos y despliegue

### 2.1. Contexto del sistema

```mermaid
flowchart LR
    usuario["Usuario (Consulta su propio dataset)"]
    sistema["Wikipedia Article Analysis (Responde Q1 a Q5 sobre artículos de Wikipedia)"]
    wikimedia["API de Wikimedia (Sistema externo: provee las imágenes)"]

    usuario -- "Envía su dataset y recibe los resultados" --> sistema
    sistema -- "Obtiene imágenes de artículos (HTTPS)" --> wikimedia
```

*Figura 1 — Diagrama de contexto C4 (fuente PlantUML en [01-contexto.puml](Diagramas/C4Model/01-contexto.puml)).*

Cada usuario interactúa con el sistema a través del cliente: este lee los archivos Parquet del dataset (artículos de Wikipedia en inglés y francés) y los envía por TCP. Los resultados vuelven al cliente, que escribe un CSV por consulta y las imágenes de Q2. La única dependencia externa es la API de Wikimedia, a la que Q2 accede por HTTPS para descargar esas imágenes.

### 2.2. Flujo de datos

```mermaid
flowchart LR
    C(["Client"]) -->|"artículos"| IN["Gateway<br/>ingesta"]

    IN -->|"artículos y fechas"| Q1F["Q1 Filter"]
    IN -->|"artículos y secciones"| Q2F["Q2 Filter"]
    IN -->|"abstracts"| T["Tokenizer"]

    Q2F -->|"artículos con imagen"| IMG["Image Fetcher"]

    T -->|"palabras por idioma"| Q3J["Q3 Vocabulary Join"]
    T -->|"palabras"| Q4C["Q4 Word Counter"]
    Q4C -->|"top 20 parcial"| Q4M["Q4 Top 20 Merger"]

    T -->|"largo de históricos"| Q5A["Q5 Avg Partial"]
    Q5A -->|"suma parcial"| Q5G["Q5 Avg Aggregator"]
    T -->|"largo de recientes"| Q5F["Q5 Filter"]
    Q5G -.->|"promedio"| Q5F

    Q1F -->|"Q1"| OUT["Gateway<br/>entrega"]
    IMG -->|"Q2"| OUT
    Q3J -->|"Q3"| OUT
    Q4M -->|"Q4"| OUT
    Q5F -->|"Q5"| OUT
    OUT -->|"resultados"| C2(["Client"])
```

*Figura 2 — DAG del sistema (fuente en [tp-disenio-dag.mmd](Diagramas/DAG/tp-disenio-dag.mmd)).*

El cliente pide un Gateway al Load Balancer, que lo asigna por *round-robin*, y abre una conexión TCP con él. Lee los archivos en batches de 100 artículos. El Gateway le asigna un `clientID` (`<gatewayID>_<uuid>`), numera los batches y publica cada uno en tres colas, con las columnas que cada destino necesita:

* `article_dates` → **Q1 Filter:** `language`, `url`, `date_modified`.
* `article_sections` → **Q2 Filter:** `language`, `name`, `url`, `date_modified`, `image`, `sections`.
* `abstracts` → **Tokenizer:** `language`, `url`, `date_modified`, `abstract`.

El Tokenizer normaliza el abstract de cada artículo y publica, por cada batch:

* `vocabulary_<k>` → **Q3 Vocabulary Join:** pares `(word, language)` sin repetir dentro del batch. La cola se elige con `fnv32a(word) % K`.
* `word_counts_<k>` → **Q4 Word Counter:** pares `(word, count)`, donde `count` es en cuántos abstracts del batch aparece la palabra. Misma partición por hash.
* `historical_counts_<k>` → **Q5 Avg Partial:** la cantidad de palabras del abstract de cada artículo hasta 2020. La cola se elige por `batch_id mod K`.
* `recent_articles` → **Q5 Filter:** pares `(url, n_words)` de los artículos desde 2021.

Entre las etapas siguientes viaja:

* **Q2 Filter** → `image_downloads_<k>` → **Image Fetcher:** un pedido de descarga por artículo seleccionado. Además publica hacia el Gateway un manifiesto por batch con los pedidos que le corresponden. El fetcher devuelve cada imagen en fragmentos de 64 KB.
* **Q4 Word Counter** → `partial_top20` → **Q4 Top 20 Merger:** su top 20 local `(word, count)`, con el id de shard.
* **Q5 Avg Partial** → `avg_partials` → **Q5 Avg Aggregator:** `(shard, sum, count)`.
* **Q5 Avg Aggregator** → exchange `q5_average` → **Q5 Filter:** el promedio del cliente.

Cada consulta publica sus resultados en `results_<gatewayID>`, con el `clientID` en cada mensaje. El *collector* del Gateway los reenvía por el socket del cliente.

### 2.3. Despliegue

![Diagrama de despliegue](Diagramas/Despliegue/Despliegue.png)
*Figura 3 — Vista de despliegue del sistema.*

Cada proceso corre en su propio contenedor Docker y se comunica con los demás solo por red, ya sea por RabbitMQ o por TCP. No hay memoria ni archivos compartidos entre etapas. Por eso el diagrama dibuja cada etapa como un contenedor independiente con su propio grupo de réplicas: se puede distribuir lo máximo posible, ubicando cada etapa en una máquina distinta o sumando réplicas sin tocar a las demás.

El Compose se genera con `generar-compose.sh`, que recibe la cantidad de réplicas de cada etapa. La configuración de evaluación usa 3 clientes, 3 Load Balancers, 3 Gateways, 3 monitores, RabbitMQ y 3 réplicas de cada etapa, salvo el merger de Q4 y el aggregator de Q5, que son únicos.

### 2.4. Paquetes

![Diagrama de paquetes](Diagramas/Paquetes/diagrama-paquetes..png)
*Figura 4 — Dependencias entre paquetes (fuente editable en [diagrama-paquetes.mmd](Diagramas/Paquetes/diagrama-paquetes.mmd)).*

Cada componente es un ejecutable propio bajo `golang/src/`. Lo que comparten está en `golang/src/common/`:

* `config`, `logger`, `shutdown`: el arranque y el cierre de cualquier proceso. Leen las variables de entorno, fijan el nivel de log (`LOG_LEVEL`) y cierran de forma ordenada ante `SIGTERM`.
* `article`, `result`: los tipos del dominio. El artículo y el resultado de cada consulta.
* `messageprotocol/external`: protocolo binario sobre TCP entre cliente, load balancer y gateway.
* `messageprotocol/inner`: mensajes JSON entre etapas, uno por cola.
* `middleware`: abstracción sobre RabbitMQ.
* `resultpublisher`: publica los resultados de un cliente en la cola `results_<gatewayID>` del gateway que lo atiende, reutilizando conexiones.
* `healthcheck`: responde los pings UDP de los monitores y permite que un proceso deje de responder cuando detecta un error propio.
* `wal`, `walstage`: registro en disco por cliente y lo necesario para recuperar estado.
* `watermark`, `batchshard`: qué `batch_id` ya se procesaron y a qué réplica le toca cada uno (`batch_id mod K`).
* `control`, `tombstone`: liberan el estado de un cliente cuando su sesión terminó o se cortó. El Gateway avisa con `COMPLETE` o `ABORT`, y cada etapa borra lo que guardó de ese cliente y registra en un tombstone que ya terminó, para descartar mensajes atrasados (4.8).

---

## 3. Diseño interno: ingreso y consultas

Q1 y Q2 consumen directamente las colas de entrada del Gateway. Q3, Q4 y Q5 pasan antes por el Tokenizer (3.5), que prepara sus datos.

### 3.1. Comunicación entre componentes

Hay un protocolo externo, entre el usuario y el Gateway, y varios internos, entre los procesos del sistema.

**Protocolo externo (cliente, Load Balancer, Gateway)**

TCP con un formato binario propio. Todo entero es un `uint32` en *big-endian*. Un `string` o una secuencia de bytes va como su largo (`uint32`) seguido de los bytes. Cada mensaje empieza con su tipo (`uint32`). `safeio` garantiza que cada lectura o escritura se complete entera aunque el socket entregue o acepte datos parciales.

| Mensaje | Tipo | Contenido |
| --- | --- | --- |
| `ArticleBatch` | 1 | La cantidad de artículos y, de cada uno: `language`, `name`, `url`, `date_modified`, `image`, `sections` (cantidad y lista) y `abstract` |
| `Ack` | 2 | Solo el tipo |
| `EndOfRecords` | 3 | Solo el tipo |
| `GatewayAssignment` | 4 | `host:port` del Gateway |
| `Q1Result` | 5 | `url`, `date_modified` |
| `Q2Result` | 6 | `name`, `url`, `image` (bytes), `request_id`, `error_kind` |
| `Q3Result` | 7 | `word` |
| `Q4Result` | 8 | `word`, `count` |
| `Q5Result` | 9 | `url`, `word_count` |
| `Q2ImageChunk` | 10 | `image_id`, `seq` (número de fragmento, desde 0), `last` (1 en el último) y los bytes. El fragmento 0 además lleva `name` y `url` |

**Protocolos internos**

*Entre etapas (RabbitMQ, JSON).* Todos los mensajes comparten un encabezado con `type` (1 datos, 2 EOF, 3 fragmento de imagen, 4 manifiesto) y `client_id`. El JSON permite leer los mensajes directamente en la cola, y los registros del WAL, que guardan el mensaje tal como llegó. El costo es que ocupa más y cuesta más de serializar que el binario.

| Mensaje | Dónde viaja | Contenido |
| --- | --- | --- |
| Datos | Colas de entrada de cada etapa | `batch_id` y `records` |
| EOF | Las mismas colas | `total_batches`, el total `T` de batches del cliente |
| Resultado | `results_<gatewayID>` | `query_id` (1 a 5), `batch_id`, `records`, y `filter_id` o `join_id` cuando cierra cada réplica |
| Fragmento de imagen | `results_<gatewayID>` | El fragmento de una imagen de Q2 (`image_id`, `seq`, `last`, bytes) |
| Manifiesto | `results_<gatewayID>` | `batch_id` y `request_ids`: las imágenes que corresponden a ese batch |
| Pedido de descarga | `image_downloads_<k>` | `request` con `request_id`, `name`, `url` e `image_ref` |
| Promedio | Exchange `q5_average` | Un solo valor, el promedio del cliente |
| Control | Exchange `control` | Texto plano, no JSON: `ABORT <clientID>` o `COMPLETE <clientID>` |

*Configuración de RabbitMQ.*

* **Colas compartidas:** las `N` réplicas de una etapa las consumen en competencia (`article_dates`, `article_sections`, `abstracts`, `recent_articles`). Cada mensaje lo procesa una sola, la que esté libre.
* **Colas con afinidad:** cada una de las `K` réplicas de una etapa tiene su propia cola, `<nombre>_<k>` con `k` de 0 a `K-1`, y la consume ella sola (`vocabulary_<k>`, `word_counts_<k>`, `historical_counts_<k>`, `image_downloads_<k>`). Quien publica elige la cola con una clave, por ejemplo `fnv32a(word) % K`, así que una misma clave llega siempre a la misma réplica. Por eso `K`, la cantidad de réplicas de la etapa que consume la cola, no cambia mientras el sistema corre: si cambiara, la misma palabra iría a otra réplica.
* **Difusión a todas las réplicas:** el promedio de Q5 y los avisos de control (`ABORT` y `COMPLETE`) tienen que llegarle a todas las réplicas de una etapa. Para eso se publican en un exchange y cada réplica tiene su propia cola enlazada a él, así que cada una recibe una copia. Se comporta como un fanout, aunque se resuelve con exchanges *direct* y una clave de enrutamiento por réplica.
* **Confirmación y `prefetch`:** un consumidor confirma cada mensaje (`ack`) recién cuando terminó de procesarlo; hasta entonces RabbitMQ lo conserva. El `prefetch` es la cantidad de mensajes sin confirmar que RabbitMQ puede entregarle por adelantado a un consumidor. En la configuración de evaluación vale 4 en Q1 Filter y Q2 Filter, y 20 en el Tokenizer, Q3 Vocabulary Join, Q4 Word Counter, Q5 Avg Partial y Q5 Filter.

*Monitoreo.* Los procesos responden pings por UDP: `PING:<nonce>` y la respuesta `PONG:<nonce>`. Entre los monitores, el algoritmo Bully usa TCP con un mensaje binario de 8 bytes (`tipo` y `id` del emisor, ambos `uint32`): `ELECTION` (1), `OK` (2), `COORDINATOR` (3) y `HEARTBEAT` (4). Ambos se explican en la sección 4.

### 3.2. Ingreso: cliente, Load Balancer y Gateway

![Diagrama de robustez del ingreso](Diagramas/Robustez/Diagrama-robustez-ingreso.png)
*Figura 5 — Robustez del ingreso de clientes y ciclo de vida de la sesión (fuente en [Diagrama-robustez-ingreso.mmd](Diagramas/Robustez/Diagrama-robustez-ingreso.mmd)).*

**Cliente**

* **Qué hace:** lee los Parquet de `INPUT_DIR` en batches de 100 artículos, los envía al Gateway y escribe en `OUTPUT_DIR` un CSV por consulta y las imágenes de Q2.
* **Mensajes:** envía `ArticleBatch`, `EndOfRecords` y `Ack`. Recibe los resultados de las cinco consultas (`Q1Result` a `Q5Result`, y `Q2ImageChunk` para las imágenes), `Ack` y el `EndOfRecords` final.
* **Termina cuando:** recibe el `EndOfRecords` de salida y las imágenes de Q2 están completas.
* **Decisiones:**
  * Envía y recibe a la vez, con dos goroutines, porque los primeros resultados llegan mientras todavía se están mandando batches.
  * Hay un solo batch en vuelo: espera el `Ack` del Gateway antes de enviar el siguiente.

**Load Balancer**

* **Qué hace:** responde a cada conexión con la dirección de un Gateway (`GatewayAssignment`) y la cierra. No interviene después: los datos van directo del cliente al Gateway.
* **Replicación:** se puede replicar. El cliente tiene la lista de Load Balancers y consulta a uno por vez, rotando; como cualquiera responde igual, no necesitan coordinarse.
* **Estado:** un contador con el próximo Gateway a asignar.
* **Decisiones:** reparto *round-robin*: el balanceador asigna los Gateways en orden circular. Cada Load Balancer arranca el contador en una posición distinta, según su id, para que no asignen todos el mismo Gateway primero.

**Gateway**

* **Qué hace:** recibe los batches por TCP, los publica en las tres colas de entrada y devuelve al cliente los resultados que llegan por `results_<gatewayID>`. Decide cuándo termina la sesión.
* **Mensajes:** por TCP, los mismos del cliente en sentido inverso (ver 3.1). Por RabbitMQ publica en `article_dates`, `article_sections` y `abstracts`, colas compartidas por todos los Gateways, y consume `results_<gatewayID>`. Hay una cola de resultados por Gateway, porque cada resultado tiene que llegar al Gateway que tiene abierto el socket del cliente. El `clientID` es `<gatewayID>_<uuid>`: las etapas toman lo que va antes del último `_` para elegir la cola.
* **Replicación:** se puede replicar. Cada cliente queda atendido por un solo Gateway durante toda su sesión.
* **Estado:** una sesión en memoria por cliente, con lo que le falta cerrar a cada consulta.
* **Termina cuando:** las cinco consultas cerraron; recién entonces envía el `EndOfRecords` de salida. Cada consulta cierra a su manera:
  * Q1 y Q5: llegaron los `T` batches.
  * Q2: llegó, de cada batch, el manifiesto con las imágenes pedidas y todas esas imágenes, o el aviso de que no se pudo descargar.
  * Q3: llegó el EOF de cada uno de los `K` joins.
  * Q4: llegó el EOF del merger.
* **Decisiones:**
  * **Numeración sin saltos:** el `batch_id` se asigna solo a los batches con artículos, así los números van de 1 a `T` sin huecos y `T` es el total real. Un batch vacío solo recibe el `Ack`.
  * **El Gateway conoce `T`:** cuando el cliente envía `EndOfRecords`, el Gateway publica en `abstracts` un EOF con `T` y lo registra para cerrar Q1, Q2 y Q5 por su cuenta, sin esperar un EOF de esas consultas.
  * **Un envío por sesión:** cada sesión tiene su propia goroutine de envío, así un cliente lento no frena la lectura de resultados de los demás.
  * **Un resultado a la vez:** el Gateway envía cada resultado y espera el `Ack` del cliente antes del siguiente. Un mensaje de resultados se confirma a RabbitMQ recién cuando el cliente confirmó todos sus registros, así que lo que el cliente no recibió no se borra de la cola.

### 3.3. Q1 — Artículos históricos en inglés

![Diagrama de robustez de Q1](Diagramas/Robustez/DIagrama-robustez-q1.png)
*Figura 6 — Robustez de Q1 (fuente en [DIagrama-robustez-q1.mmd](Diagramas/Robustez/DIagrama-robustez-q1.mmd)).*

**Q1 Filter**

* **Qué hace:** filtra los artículos en inglés modificados hasta 2020 inclusive y devuelve `url` y `date_modified`.
* **Mensajes:** consume `article_dates` y publica en `results_<gatewayID>` un resultado por batch, con su `batch_id`.
* **Replicación:** se puede replicar. Las réplicas compiten por `article_dates`.
* **Estado:** ninguno, salvo los tombstones de los clientes que terminaron (4.8).
* **Termina cuando:** no cierra la consulta: el Gateway cierra Q1 al recibir los `T` batches (ver 3.2).
* **Decisiones:** publica un resultado por batch aunque no haya coincidencias, así el Gateway distingue "sin resultados" de "todavía no llegó". Por eso Q1 no necesita un EOF en `article_dates`.

### 3.4. Q2 — Biografías históricas y descarga de imágenes

![Diagrama de robustez de Q2](Diagramas/Robustez/DIagrama-robustez-q2.png)
*Figura 7 — Robustez de Q2 (fuente en [DIagrama-robustez-q2.mmd](Diagramas/Robustez/DIagrama-robustez-q2.mmd)).*

Q2 se divide en dos etapas para no consultar Internet por artículos que no cumplen el filtro: el Q2 Filter decide qué imágenes hay que bajar y el Image Fetcher las baja.

**Q2 Filter**

* **Qué hace:** selecciona los artículos modificados hasta 2020 inclusive que tienen una sección `biography` o `biographie` y una referencia de imagen.
* **Mensajes:** consume `article_sections`. Por cada artículo seleccionado publica un pedido en `image_downloads_<k>` (`request_id`, `name`, `url`, `image_ref`). Por cada batch publica además un manifiesto para el Gateway, con el `batch_id` y los `request_id` de ese batch, aunque la lista esté vacía.
* **Replicación:** se puede replicar. Las réplicas compiten por `article_sections`.
* **Estado:** ninguno, salvo los tombstones de los clientes que terminaron (4.8).
* **Termina cuando:** no cierra la consulta: el Gateway la cierra al recibir los manifiestos de 1 a `T` y todas las imágenes que declaran (ver 3.2).
* **Decisiones:**
  * **`request_id` determinístico:** `<batch_id>:<índice>`. Si un batch se reentrega, genera los mismos pedidos.
  * **Un fetcher fijo por imagen:** se elige con `fnv32a(clientID, request_id) % K`. Los fragmentos de una imagen salen siempre de un solo fetcher y no se intercalan con los de otro. El hash incluye el `request_id`, no solo el cliente, para que la carga se reparta parejo.
  * **Un manifiesto por batch:** el Gateway sabe qué imágenes esperar sin depender de un EOF de los fetchers.

**Image Fetcher**

* **Qué hace:** descarga cada imagen de Wikimedia por HTTPS (`image_ref`), la parte en fragmentos de 64 KiB y los publica para el cliente. Si no la puede descargar, publica un `Q2Result` sin imagen, con el motivo en `error_kind` (por ejemplo `http_404` o `http_429`).
* **Mensajes:** consume `image_downloads_<k>` y publica en `results_<gatewayID>` fragmentos (`Q2ImageChunk`) o el `Q2Result` de error.
* **Replicación:** se puede replicar. Cada fetcher tiene su propia cola, así que no compiten.
* **Estado:** la imagen que está bajando, en un archivo temporal que se borra al publicarla.
* **Termina cuando:** no cierra la consulta: el Gateway da por completo cada pedido cuando recibe el último fragmento de la imagen o, si no se pudo descargar, el `Q2Result` con el error.
* **Decisiones:**
  * **Etapas separadas:** un receptor de pedidos, descargadores configurables (`Q2_DOWNLOAD_WORKERS`) y un único publicador. Se publica una imagen mientras se descargan otras. Un tope de pedidos pendientes (`Q2_MAX_PENDING_REQUESTS`) evita acumular trabajo.
  * **Una descarga por segundo en total:** la API externa tiene cuotas de uso, así que las descargas se espacian. Los Image Fetchers se turnan sin comunicarse: usan el reloj, y el fetcher número `k` solo inicia una descarga en los segundos que cumplen `segundo mod K = k`, con `K` la cantidad de Image Fetchers. Así, en cada segundo le toca iniciar a uno solo.
  * **Timeout y reintentos:** cada descarga tiene un timeout total de 5 s, reintentos incluidos, y hasta 3 reintentos. Se reintenta ante errores de red y respuestas 408 y 429, esperando 1 s o lo que indique el encabezado `Retry-After` si entra en el timeout.
  * **Validación de la descarga:** una respuesta vacía, o de un tamaño distinto de `Content-Length`, se trata como error y se reintenta.
  * **La imagen no pasa entera por memoria:** se descarga a un archivo y se lee por fragmentos.

![Diagrama de actividad de Q2](Diagramas/actividad/actividad%20q2.png)
*Figura 8 — Flujo interno de descarga y publicación en Q2 (fuente en [actividad q2.puml](Diagramas/actividad/actividad%20q2.puml)).*

<!-- TODO figura 8 (Q2, actividad): sacar "los filtros coordinan el conteo de batches" y el EOF de cada filtro a los fetchers; el reparto no es round-robin sino por hash; el Gateway no espera el EOF de los fetchers sino los manifiestos y las imágenes declaradas. -->

**Entrega al cliente.** El Gateway envía cada fragmento y espera el `Ack` del cliente. El cliente los guarda en un archivo parcial y, al recibir el último, lo convierte en la imagen definitiva. `q2_results.csv` agrega dos columnas: `status` (`downloaded` o `failed`) y `error_kind`.

![Diagrama de secuencia de Q2](Diagramas/secuencia/secuencia%20q2-entrega-imagen-chunks.png)
*Figura 9 — Secuencia de descarga y entrega fragmentada por chunks en Q2 (fuente en [secuencia q2-entrega-imagen-chunks.puml](Diagramas/secuencia/secuencia%20q2-entrega-imagen-chunks.puml)).*

### 3.5. Tokenizer

* **Qué hace:** normaliza el abstract de cada artículo y, por cada batch, publica las cuatro salidas que alimentan Q3, Q4 y Q5.
* **Normalización:** pasa el texto a minúsculas, extrae las palabras (secuencias de letras, dígitos y `_`) y descarta las stopwords (las listas de NLTK en inglés y francés, las mismas del notebook de referencia) y los tokens formados solo por dígitos.
* **Mensajes:** consume `abstracts`. Por cada batch publica en `vocabulary_<k>`, `word_counts_<k>`, `historical_counts_<k>` y `recent_articles` (contenido en 2.2). Al recibir el EOF con `T`, lo reenvía a esas mismas colas.
* **Replicación:** se puede replicar. Las réplicas compiten por la cola `abstracts`.
* **Estado:** ninguno. Cualquier réplica puede procesar cualquier batch.
* **Decisiones:**
  * **Un mensaje por batch y por destino, aunque vaya vacío.** Así cada consumidor ve todos los números de 1 a `T` y sabe cuándo cerró.
  * **El reparto depende de lo que cada consumidor necesita.** Las palabras (Q3 y Q4) se reparten por `fnv32a(word) % K`, con `K` la cantidad de réplicas de la etapa que las consume, para que todas las apariciones de una palabra lleguen al mismo shard: las de inglés y francés se cruzan en un mismo join, y cada counter cuenta una parte disjunta. Los conteos de Q5 se reparten por `batch_id mod K`, para que un batch reentregado caiga siempre en el mismo partial y se pueda descartar como repetido.
  * **Los abstracts vacíos no cuentan para Q5.** Un abstract no vacío que queda sin palabras sí cuenta, con 0.

**Ejemplo.** Un batch con dos artículos:

| Artículo | Idioma | Año | Abstract |
| --- | --- | --- | --- |
| A | `en` | 2019 | `The cat sat on the mat. The cat 2019` |
| B | `fr` | 2022 | `Le chat dort sur le tapis` |

Tras normalizar, A queda en `cat sat mat cat` (4 palabras, con repetidas) y B en `chat dort tapis` (3). El batch produce:

| Salida | Contenido |
| --- | --- |
| `vocabulary` | `(cat,en)`, `(sat,en)`, `(mat,en)`, `(chat,fr)`, `(dort,fr)`, `(tapis,fr)` |
| `word_counts` | `cat 1`, `sat 1`, `mat 1`, `chat 1`, `dort 1`, `tapis 1`. `cat` vale 1 aunque aparezca dos veces: cuenta abstracts, no apariciones |
| `historical_counts` | `[4]` (artículo A, hasta 2020) |
| `recent_articles` | `(urlB, 3)` (artículo B, desde 2021) |

### 3.6. Q3 — Palabras compartidas en inglés y francés

![Diagrama de robustez de Q3](Diagramas/Robustez/DIagrama-robustez-q3.png)
*Figura 10 — Robustez de Q3 (fuente en [DIagrama-robustez-q3.mmd](Diagramas/Robustez/DIagrama-robustez-q3.mmd)).*

**Q3 Vocabulary Join**

* **Qué hace:** devuelve las palabras que aparecen tanto en abstracts en inglés como en francés de un mismo cliente, sin repetir y sin filtrar por fecha.
* **Mensajes:** consume `vocabulary_<k>`: por cada batch, los pares `(word, language)` que le tocan según el hash de la palabra, ya normalizados por el Tokenizer (minúsculas, sin stopwords ni tokens numéricos) y sin repetir dentro del batch. El Tokenizer envía un mensaje por batch a cada Q3 Vocabulary Join, aunque vaya vacío, para que cada uno vea todos los números de 1 a `T`. Publica en `results_<gatewayID>` un resultado por batch con las palabras que acaban de aparecer en los dos idiomas, solo si hay alguna, y al terminar un EOF con su `join_id`.
* **Replicación:** se puede replicar. Cada Q3 Vocabulary Join tiene su propia cola, `vocabulary_<k>`, y una palabra llega siempre al mismo (cola con afinidad, ver 3.1).
* **Estado:** por cliente, para cada palabra, si apareció en inglés, en francés y si ya se envió.
* **Termina cuando:** recibió el EOF con `T` y vio todos los batches de 1 a `T`. Entonces publica lo pendiente y su EOF. El Gateway cierra Q3 cuando llegaron los EOF de los `K` joins (ver 3.2).
* **Decisiones:**
  * **Reparto por palabra:** el Tokenizer envía cada palabra a la cola que corresponde a `fnv32a(word) % K`. Así todas las apariciones de una palabra, en inglés y en francés, llegan al mismo join, sin un nodo central que cruce los vocabularios.
  * **Resultados en streaming:** una palabra se publica ni bien aparece en los dos idiomas, sin esperar al final de la entrada, y una sola vez. La versión en inglés y la francesa pueden llegar en cualquier orden, en el mismo batch o en batches distintos.
  * **Resultados identificables:** cada resultado indica qué join lo produjo (`join_id`) y de qué batch viene (`batch_id`). Con eso el Gateway reconoce un resultado que le llega repetido y no lo envía dos veces al cliente.

### 3.7. Q4 — Top 20 de palabras más frecuentes

![Diagrama de robustez de Q4](Diagramas/Robustez/DIagrama-robustez-q4.png)
*Figura 11 — Robustez de Q4 (fuente en [DIagrama-robustez-q4.mmd](Diagramas/Robustez/DIagrama-robustez-q4.mmd)).*

**Q4 Word Counter**

* **Qué hace:** cuenta, por cliente, en cuántos abstracts aparece cada palabra que le toca (una vez por abstract, sin stopwords) y publica su top 20 local.
* **Mensajes:** consume `word_counts_<k>`: por cada batch, pares `(word, count)`, donde `count` es en cuántos abstracts del batch aparece la palabra (ver el ejemplo en 3.5). El Tokenizer envía un mensaje por batch a cada Q4 Word Counter, aunque vaya vacío, para que cada uno vea todos los números de 1 a `T`. Publica en `partial_top20` su top 20 junto con su id de shard.
* **Replicación:** se puede replicar. Cada Q4 Word Counter tiene su propia cola, `word_counts_<k>`, y una palabra llega siempre al mismo (cola con afinidad, ver 3.1).
* **Estado:** por cliente, el conteo de cada palabra y qué batches ya vio.
* **Termina cuando:** recibió el EOF con `T` y vio todos los batches de 1 a `T`. Entonces publica su top 20 local.
* **Decisiones:**
  * **Reparto por palabra:** es el mismo hash que usa Q3, `fnv32a(word) % K`. Cada Q4 Word Counter cuenta una parte disjunta del vocabulario, así que el conteo de una palabra está completo en un solo lugar.
  * **Alcanza con el top 20 local:** una palabra fuera del top 20 de su shard ya tiene al menos veinte palabras por delante, así que no puede entrar al top 20 global.
  * **Desempate determinístico:** se ordena por cantidad descendente y, si empatan, por palabra ascendente. El resultado no depende del orden en que llegaron los batches.

**Q4 Top 20 Merger**

* **Qué hace:** junta los tops parciales de todos los Q4 Word Counter y publica el top 20 global.
* **Mensajes:** consume `partial_top20` y publica en `results_<gatewayID>` los 20 resultados `(word, count)` y un EOF.
* **Replicación:** es único, porque necesita los tops de todos los shards de un cliente.
* **Estado:** por cliente, el top recibido de cada shard.
* **Termina cuando:** tiene el top de cada uno de los `K` shards. Entonces publica el top global y el EOF, con el que el Gateway cierra Q4 (ver 3.2).
* **Decisiones:** **un top por shard**, identificado por su `shard`. Si el mismo top parcial llega dos veces se toma una sola vez, así el top global no repite palabras.

### 3.8. Q5 — Artículos recientes por encima del promedio histórico

![Diagrama de robustez de Q5](Diagramas/Robustez/DIagrama-robustez-q5.png)
*Figura 12 — Robustez de Q5 (fuente en [DIagrama-robustez-q5.mmd](Diagramas/Robustez/DIagrama-robustez-q5.mmd)).*

Q5 compara dos grupos de artículos que llegan por caminos separados: los de hasta 2020, con los que se calcula el promedio histórico de palabras por abstract, y los desde 2021, que se comparan contra ese promedio. Los recientes pueden llegar antes de que el promedio esté calculado, así que el Q5 Filter los retiene hasta que llega.

**Q5 Avg Partial**

* **Qué hace:** suma las palabras y cuenta los artículos históricos de los batches que le tocan, y publica su suma y su cantidad.
* **Mensajes:** consume `historical_counts_<k>`: la cantidad de palabras del abstract de cada artículo hasta 2020. Publica en `avg_partials` `(shard, sum, count)`.
* **Replicación:** se puede replicar. El batch `batch_id` va al Q5 Avg Partial número `batch_id mod K`, que tiene su propia cola (cola con afinidad, ver 3.1).
* **Estado:** por cliente, la suma y la cantidad acumuladas y qué batches ya vio.
* **Termina cuando:** recibió el EOF con `T` y vio todos los batches que le corresponden. Entonces publica su suma y su cantidad.
* **Decisiones:**
  * **Suma y cantidad, no promedios:** nunca se promedian promedios parciales. Se suman las sumas y las cantidades y se divide al final.
  * **Afinidad por `batch_id`:** un batch que se reentrega cae siempre en el mismo Q5 Avg Partial, que lo reconoce como repetido y no lo suma dos veces.

**Q5 Avg Aggregator**

* **Qué hace:** junta los parciales de todos los Q5 Avg Partial, calcula el promedio histórico del cliente y lo difunde a los Q5 Filter.
* **Mensajes:** consume `avg_partials`. Publica el promedio del cliente, un único valor, en el exchange `q5_average`, que lo difunde a todos los Q5 Filter (ver 3.1).
* **Replicación:** es único, porque necesita los parciales de todos los shards de un cliente.
* **Estado:** por cliente, el parcial recibido de cada shard.
* **Termina cuando:** tiene el parcial de cada uno de los `K` shards. Entonces calcula y publica el promedio.
* **Decisiones:**
  * **Un parcial por shard:** si el mismo parcial llega dos veces se toma una sola vez.
  * **Promedio entero:** `suma / cantidad`, truncado. Como la cantidad de palabras es entera, `n_words > promedio` da lo mismo con el promedio exacto o con el truncado. Si el cliente no tiene artículos hasta 2020, el promedio es 0.
  * **Difusión del promedio:** cualquier réplica de Q5 Filter puede recibir artículos recientes de un cliente, así que todas necesitan el promedio de ese cliente. Por eso el Aggregator no lo envía a una réplica en particular: lo difunde a todas.

**Q5 Filter**

* **Qué hace:** selecciona los artículos desde 2021 cuya cantidad de palabras supera el promedio histórico del cliente.
* **Mensajes:** consume los artículos recientes de `recent_articles` (`url`, `n_words`) y, por separado, el promedio de cada cliente, que le llega a su cola `q5_average_<i>` (una por réplica, ver 3.1). Publica en `results_<gatewayID>` un resultado por batch, `(url, word_count)` de los que superan el promedio, aunque no haya ninguno.
* **Replicación:** se puede replicar. Las `N` réplicas compiten por `recent_articles` y el promedio llega a todas.
* **Estado:** por cliente, el promedio y los artículos que llegaron antes que él, guardados en disco para no acumularlos en memoria.
* **Termina cuando:** no cierra la consulta: el Gateway cierra Q5 al recibir los `T` batches (ver 3.2).
* **Decisiones:**
  * **Retener hasta tener el promedio:** al llegar, se publican los que superan estrictamente el promedio. Desde entonces cada batch nuevo se filtra y se publica directo, sin retener.
  * **Un resultado por batch, aunque vacío:** igual que Q1, así el Gateway sabe que el batch se procesó.

![Diagrama de actividad de Q5 Filter](Diagramas/actividad/actividad%20q5-filter.png)
*Figura 13 — Manejo de candidatos retenidos y llegada del promedio en el Q5 Filter (fuente en [actividad q5-filter.puml](Diagramas/actividad/actividad%20q5-filter.puml)).*

<!-- TODO figura 13 (Q5, actividad): sacar la "barrera de conteo (`q5_filter_control`)", el `pendingStore`, las tandas de 1000 artículos y el EOF de Q5; el filter no emite EOF, el Gateway cierra por batch_id. -->

![Diagrama de secuencia de Q5](Diagramas/secuencia/secuencia%20q5-promedio.png)
*Figura 14 — Convergencia del cálculo del promedio global y el filtrado de recientes en Q5 (fuente en [secuencia q5-promedio.puml](Diagramas/secuencia/secuencia%20q5-promedio.puml)).*

---

## 4. Tolerancia a fallas

### 4.1. Qué fallas se contemplan

Un contenedor puede caer en cualquier punto de su ejecución, sin apagado ordenado. `docker kill` envía `SIGKILL`, que equivale a un corte de luz del proceso: no se vacían los buffers y una escritura en curso queda a medias. El contenedor reinicia con el disco que tenía.

**Qué se contempla**

* **Caída de cualquier contenedor propio:** un Q4 Word Counter muere a mitad de un batch, o un Gateway muere con sesiones abiertas.
* **Caídas superpuestas:** un contenedor puede estar caído mientras otro se recupera, y el mismo contenedor puede volver a caer mientras recupera su estado.
* **Caída del cliente o del Gateway:** la consulta no se retoma. Vuelve a empezar como una consulta nueva y el sistema libera lo que dejó la anterior. Al Gateway lo reinicia su monitor. Al cliente no lo reinicia ningún monitor, porque no es un componente del sistema sino un programa que lanza el usuario.
* **Caída de un monitor, incluido el líder:** se elige otro líder con Bully (4.4).
* **Mensajes repetidos:** RabbitMQ reentrega todo lo que no tuvo `ACK` si el proceso cae antes de confirmarlo.
* **Conexión cortada con RabbitMQ o con el otro extremo de un socket:** el proceso termina y se reinicia (4.3).

**Qué suponemos**

* **RabbitMQ no cae.** Lo establece el enunciado. Por eso las colas no son durables y los monitores no lo vigilan.
* **No caen los tres monitores a la vez.** La cátedra lo permite. Si cayeran, nadie reiniciaría nada.
* **Wikimedia puede fallar.** El Image Fetcher reintenta y, si no lo logra, degrada a "sin imagen". No se considera una falla del sistema.

### 4.2. Qué pasa si cae cada componente

Un monitor reinicia a todos los contenedores del sistema salvo al cliente (4.3). Esta tabla resume qué se pierde con cada caída y qué mecanismo lo resuelve. Cada mecanismo se explica en las secciones siguientes.

| Componente | Qué se pierde | Cómo se recupera |
| --- | --- | --- |
| **Cliente** | La consulta en curso | La rehace desde cero con una sesión nueva. El sistema libera lo que esa consulta había ocupado (4.9) |
| **Load Balancer** | Nada, no tiene estado | El cliente prueba con otro Load Balancer (4.9) |
| **Gateway** | Las conexiones de sus clientes y sus sesiones | Las sesiones abiertas quedan registradas en un WAL. Al reiniciar se liberan, y los clientes rehacen la consulta (4.8, 4.9) |
| **Q1 Filter, Q2 Filter y Tokenizer** | Nada, no tienen estado | El mensaje que estaba en proceso vuelve a la cola y lo reprocesa otra réplica. Los duplicados se descartan (4.5, 4.7) |
| **Etapas con estado:** Image Fetcher, Q3 Vocabulary Join, Q4 Word Counter, Q4 Top 20 Merger, Q5 Avg Partial, Q5 Avg Aggregator y Q5 Filter | El estado en memoria | Se reconstruye desde el WAL y se completa lo que faltaba emitir (4.6) |
| **Monitor** | La detección de caídas, si era el líder | Los demás monitores eligen un líder nuevo (4.4) |

![Diagrama de robustez operativa](Diagramas/Robustez/Diagrama-robustez-operativa.png)
*Figura 15 — Robustez operativa: detección y reinicio, recuperación del procesamiento y liberación de sesiones (fuente en [Diagrama-robustez-operativa.mmd](Diagramas/Robustez/Diagrama-robustez-operativa.mmd)).*

### 4.3. Detección de caídas y reinicio

Para detectar y reiniciar contenedores caídos se implementaron los monitores: contenedores propios, separados de los que procesan datos. Cada uno recibe la lista de contenedores a vigilar y, mientras es líder, verifica periódicamente que cada uno responda. Cuando uno deja de responder, le pide a Docker que lo reinicie. Qué monitor es el líder lo decide Bully (4.4).

* **Falla que resuelve:** un contenedor que cae no vuelve solo, y la etapa que lo contenía deja de avanzar.
* **Cómo funciona:**
  * El líder le envía a cada contenedor un `PING` por UDP con un identificador único (*nonce*) una vez por segundo y espera un `PONG` con el mismo nonce durante 500 ms. El nonce evita confundir la respuesta atrasada de un ping anterior.
  * Cuando un contenedor acumula varios pings seguidos sin respuesta, se lo reinicia.
  * Aunque el mensaje sea un `PING`, se trata de un *healthcheck* y no de un simple ping de red, porque la respuesta refleja el estado del componente: un worker que sufre un error del que no puede recuperarse, por ejemplo una falla al escribir el WAL, deja de responder a propósito. El monitor lo reinicia como si hubiera caído.
  * Docker se usa solo para reiniciar. Que un contenedor esté vivo lo decide la respuesta al `PING`, no Docker.
* **Configuración:**
  * `TARGETS`: lista de contenedores que vigila el monitor.
  * `CHECK_INTERVAL_MS` (1000): intervalo entre pings.
  * `PING_TIMEOUT_MS` (500): tiempo que se espera el `PONG` antes de contar el ping como perdido.
  * `MAX_MISSED_PINGS` (5): cantidad de pings seguidos sin respuesta antes de reiniciar un contenedor.
  * `RESTART_COOLDOWN_SEC` (8): segundos que se espera antes de volver a reiniciar el mismo contenedor, para darle tiempo a arrancar.
  * `STARTUP_GRACE_SEC` (5): segundos que espera un monitor, después de convertirse en líder, antes de empezar a hacer pings.
  * Para pedir el reinicio, el monitor se comunica con Docker por el socket `/var/run/docker.sock`, que se monta solo en los contenedores de los monitores.
* **Límites:** una rutina colgada sin error (por ejemplo, un deadlock) no se detecta, porque el proceso sigue respondiendo el `PING`.
* **Alternativas descartadas:**
  * *Heartbeats desde cada contenedor hacia el monitor:* cada contenedor tendría que saber quién es el líder, y el líder cambia con cada elección. Con el `PING` los contenedores son pasivos, y cada componente decide a su manera cuándo responder.
  * *Responder `NOK` ante un error:* el monitor ya cuenta como fallida cualquier respuesta distinta de `PONG`, así que daría lo mismo. Se decidió dejar de responder, que es más simple.
* **Implementación:** el responder de cada contenedor está en `common/healthcheck`. Los pings, los umbrales y el reinicio están en `monitor/monitor`, en `healthchecker.go` y `docker_restarter.go`.

### 4.4. Elección de líder (Bully)

Solo un monitor puede hacer los pings y reiniciar contenedores en un momento dado. Si lo hicieran todos, varios reiniciarían el mismo contenedor a la vez. Y si hubiera un único monitor, su caída dejaría al sistema sin reinicios. Por eso hay varios monitores que eligen un líder con Bully, implementado por nosotros.

* **Falla que resuelve:** que el monitor caiga y nadie reinicie nada, o que varios monitores reinicien a la vez el mismo contenedor.
* **Cómo funciona:**
  * Cada monitor tiene un ID fijo (`MONITOR_ID`) y conoce a los demás (`PEERS`). Siempre lidera el de ID mayor que esté vivo.
  * Se comunican por TCP, en el puerto 9091, con los mensajes `ELECTION`, `OK` y `COORDINATOR` del algoritmo, y un `HEARTBEAT` que el líder envía periódicamente. Cada mensaje ocupa 8 bytes: el tipo y el ID de quien lo envía, de 4 bytes cada uno.
  * Un monitor inicia una elección cuando arranca, cuando deja de recibir `HEARTBEAT` del líder o cuando recibe uno de un líder de ID menor al suyo. Por eso un monitor de ID mayor que vuelve a levantarse le toma el liderazgo al actual.
  * El líder incluye a los demás monitores entre los contenedores que vigila, así que reinicia a uno caído, incluso al líder anterior.
* **Configuración:**
  * Intervalo entre `HEARTBEAT` (1 s).
  * Tiempo sin `HEARTBEAT` para dar por caído al líder (3 s).
  * Tiempos de espera de la elección: 1,5 s por un `OK` antes de proclamarse líder, y 3 s por el `COORDINATOR` después de recibir un `OK`. Si no llega, empieza otra elección.
* **Límites:** durante una elección, que dura unos pocos segundos, nadie hace pings. Si dos monitores se creyeran líderes a la vez, lo peor que pasa es que un contenedor se reinicie dos veces.
* **Alternativas descartadas:** *anillo*, que con tres nodos no aporta nada y hay que rearmarlo cada vez que uno cae.
* **Implementación:** la máquina de estados de la elección está en `monitor/monitor/bully.go` y el formato de los mensajes en `bully_protocol.go`.

### 4.5. Identidad del batch: deduplicación y cierre

Para reconocer un batch repetido, cada batch necesita una identidad. La asigna el Gateway: recibe todos los batches de un cliente por una sola conexión y en orden, así que es el único punto del sistema que puede numerarlos de forma consecutiva sin coordinarse con nadie. Una réplica de otra etapa solo ve una parte de los batches y puede reiniciarse, así que no podría. Ese número, el `batch_id`, viaja en todos los mensajes y se usa para descartar repetidos y para saber cuándo terminó una consulta.

* **Falla que resuelve:** cualquier etapa puede caer después de publicar su salida y antes de confirmar la entrada (`ACK`). RabbitMQ entonces reentrega esa entrada, otra réplica la reprocesa, y las etapas siguientes reciben el mismo batch dos veces. Sin identidad no pueden distinguir un repetido de un batch nuevo.
  * Las etapas que acumulan (Q3, Q4 y Q5) contarían dos veces lo mismo. Por ejemplo, el Q4 Word Counter sumaría dos veces las palabras de un batch.
  * El Gateway enviaría resultados repetidos al cliente.
  * El cierre también se afecta: un EOF repetido, o que llega antes que un batch demorado, podría dar por terminada la consulta con datos incompletos.
* **Cómo funciona:**
  * **Identidad:**
    * El Gateway numera de 1 a `T` los batches de cada cliente. Cuando el cliente envía `EndOfRecords`, que indica que terminó de mandar artículos, el Gateway ya conoce `T`. Para que las etapas de Q3, Q4 y Q5 lo conozcan, publica un EOF con ese total en `abstracts`, la cola que consume el Tokenizer, y el Tokenizer lo reenvía a esas etapas. Q1 y Q2 no lo necesitan: el Gateway las cierra por su cuenta con `T`.
    * Cada etapa publica un mensaje por cada `batch_id` que recibe, aunque quede vacío, y conserva el `batch_id` original. Reprocesar un batch produce los mismos mensajes con los mismos `batch_id`.
  * **Deduplicación:**
    * Cada etapa con estado guarda, por cliente, una *marca de agua*: el menor `batch_id` que todavía no vio y el conjunto de los mayores que sí vio. Un batch con `batch_id` menor que la marca o ya incluido en el conjunto es un repetido y se descarta. Los IDs son consecutivos justamente para esto: con IDs arbitrarios habría que guardar cada ID visto, y el estado crecería con la cantidad de batches.
    * Se deduplica donde convergen todas las copias de un batch: los shards de Q3, Q4 y Q5, el Q4 Top 20 Merger, el Q5 Avg Aggregator y el Gateway, antes de entregar al cliente. Las etapas sin estado no deduplican, solo propagan el `batch_id`.
    * En las colas con afinidad, `batch_id mod K` decide el shard. Cada shard recibe siempre los mismos batches (por ejemplo el shard 1, con `K = 3`, los 1, 4, 7…), así que puede aplicar su marca de agua y calcular cuántos le tocan hasta `T`.
  * **Cierre:** se cierra una consulta cuando se conoce `T` y se vieron todos los `batch_id` de 1 a `T`, sin importar el orden de llegada ni si alguno llegó repetido. Las réplicas no se coordinan entre sí para esto: el Tokenizer, por ejemplo, reenvía el EOF a los shards tal como lo recibe. Cada consulta cierra así:
    * Q1: el Gateway, cuando recibió los `T` batches.
    * Q2: el Gateway, cuando recibió el manifiesto de cada batch y todas las imágenes que declaran.
    * Q3: cada Q3 Vocabulary Join cierra al ver su parte de `1..T` y envía su EOF. El Gateway cierra cuando llegaron los de los `K` joins.
    * Q4: cada Q4 Word Counter cierra al ver su parte y publica su top. El Q4 Top 20 Merger cierra cuando tiene el de los `K` shards y envía el EOF.
    * Q5: cada Q5 Avg Partial cierra al ver su parte y publica su suma y su cantidad. El Q5 Avg Aggregator calcula el promedio cuando tiene los de los `K` shards. El Gateway cierra Q5 cuando recibió los `T` batches que publican los Q5 Filter.
* **Límites:** cada etapa tiene que producir, para un mismo batch de entrada, los mismos mensajes con los mismos `batch_id`. Eso implica no depender de un contador propio ni del orden de llegada: el Tokenizer, por ejemplo, calcula a qué shard va cada palabra a partir del contenido. Si usara un contador de la réplica, un reproceso generaría otro ID y el repetido pasaría por nuevo.
* **Alternativas descartadas:**
  * *IDs aleatorios o contadores por réplica:* un reproceso generaría otro ID, así que el repetido no se detectaría. Además, sin IDs consecutivos no hay marca de agua.
  * *Deduplicar solo en el Gateway:* Q4 y Q5 ya habrían sumado el duplicado.
* **Implementación:** `common/watermark` (marca de agua), `common/batchshard` (reparto `batch_id mod K`) y `batchTracker` en el Gateway.

### 4.6. Estado en disco: WAL y snapshot

Las etapas que acumulan estado (Q3, Q4, Q5 y el Image Fetcher) lo pierden si el contenedor cae, y RabbitMQ no les vuelve a entregar lo que ya confirmaron. Por eso cada una guarda en disco lo que recibe, de modo que al reiniciar pueda reconstruir su estado hasta donde estaba. Para eso usan un *write-ahead log* (WAL): antes de modificar su estado, la etapa agrega al final de un archivo el mensaje que recibió. Hay un WAL por cliente. El Gateway usa el mismo formato para registrar las sesiones que tiene abiertas.

* **Falla que resuelve:** una caída borra la memoria. Sin el WAL, el Q4 Word Counter perdería los conteos de todos sus clientes, y el Q3 Vocabulary Join su vocabulario. Con el WAL se reconstruye el estado exacto que tenía. El `ACK` a RabbitMQ se envía recién cuando el mensaje quedó en disco: lo que se confirmó está guardado, y lo que no, RabbitMQ lo reentrega.
* **Cómo funciona:**
  * **Formato:** un directorio por cliente (`<DATA_DIR>/<clientID>/`) con un archivo de registros de la forma `[largo del cuerpo: 4 bytes][tipo: 1 byte][n: 8 bytes][cuerpo]`. El `n` es el `batch_id`. Ningún registro tiene tipo 0, y al leer, un registro es válido si su tipo no es 0 y su largo no supera lo que queda del archivo. El primero que no cumple marca el final del log: lo que sigue es una escritura cortada por una caída, y se descarta.
  * **Un registro por batch:** cada mensaje de entrada es un batch con su `batch_id`, y se guarda, se deduplica y se confirma de a uno. Así, después de una caída, la marca de agua indica con exactitud qué batches ya están guardados. Un registro que agrupara varios batches no permitiría saber cuáles de ellos ya se tenían.
  * **Escritura:** el registro se escribe y se sincroniza a disco con `fsync` (`File.Sync` en Go) antes de modificar el estado en memoria y antes del `ACK`.
    * **Por qué `fsync`:** que un `write` termine bien solo significa que los datos llegaron a la caché del sistema operativo, no que estén en el disco ([write(2)](https://man7.org/linux/man-pages/man2/write.2.html)). `fsync` bloquea hasta que el dispositivo confirma la escritura, incluida su propia caché ([fsync(2)](https://man7.org/linux/man-pages/man2/fsync.2.html), [os.File.Sync](https://pkg.go.dev/os#File.Sync)). Un `Flush` de `bufio` no alcanza: solo pasa al sistema operativo lo que estaba en el buffer del proceso, que es lo mismo que hace un `write` ([Go by Example](https://gobyexample.com/writing-files)).
    * **Directorios:** el `fsync` de un archivo no asegura que su entrada en el directorio también esté en disco. Por eso, después de crear, renombrar o borrar archivos, también se sincroniza el directorio.
    * **Alcance:** ante un `docker kill` el kernel sigue vivo y conserva su caché, así que alcanzaría con el `write`. El `fsync` cubre además un corte de luz o la caída del host.

    Si la escritura falla, se trunca al último registro válido y se reintenta, hasta 3 veces. Si sigue fallando, el worker se marca con error y se reinicia.
  * **Orden de operaciones al recibir un mensaje**, en el paquete compartido `walstage` que usan Q4 Word Counter, Q4 Top 20 Merger, Q5 Avg Partial y Q5 Avg Aggregator:
    1. Se decodifica. Si es inválido, se descarta.
    2. Se descarta si el cliente ya terminó (tombstone, ver 4.8).
    3. Se descarta si es repetido (marca de agua).
    4. Se agrega al WAL.
    5. Se aplica al estado en memoria.
    6. Si la consulta cerró, se publica el resultado esperando los *confirms* de RabbitMQ, se registra `EMITIDO`, se agrega el tombstone y se borra el WAL del cliente.
    7. `ACK`.
  * **Recuperación:** al arrancar, por cada cliente que tenga directorio:
    1. Si tiene tombstone (4.8), se borra su WAL.
    2. Si no, se carga el último snapshot, si existe, y se reaplican los registros del log. Un registro cortado al final por la caída se descarta y el archivo se trunca ahí.
    3. Si el log tiene `EMITIDO`, solo falta limpiar. Si la consulta había cerrado pero no hay `EMITIDO`, se vuelve a publicar el resultado: puede llegar dos veces, y quien lo recibe lo descarta por su `batch_id`.
  * **Snapshot:** cada cierta cantidad de entradas de un cliente (`Q3_SNAPSHOT_INTERVAL`, `Q4_SNAPSHOT_INTERVAL` y `Q5_SNAPSHOT_INTERVAL`), la etapa guarda una foto de su estado en JSON y empieza un log nuevo. En el compose generado el intervalo es 1000 para Q3 y 100 para Q4 y Q5. Cada par de foto y log lleva un número de generación. El orden evita dejar el estado inconsistente si el contenedor cae en el medio:
    1. Escribe la foto en un archivo temporal y lo sincroniza a disco.
    2. Crea el log de la generación siguiente, vacío.
    3. Renombra el archivo temporal a su nombre definitivo. El renombrado es atómico: es el momento en que la nueva generación pasa a existir.
    4. Borra la generación anterior.

    Al recuperar se usa la generación más alta que tenga su foto completa. Si la caída ocurre antes del renombrado, queda en uso la generación anterior, con su log íntegro. Lo usan Q3 Vocabulary Join, Q4 Word Counter y Q5 Avg Partial, que reciben un registro por batch del cliente.
* **Qué guarda cada etapa:**

| Etapa | Qué registra el WAL | Al recuperar |
| --- | --- | --- |
| Q4 Word Counter | Cada batch recibido tal cual. Snapshot: conteos, marca de agua y total | Carga el snapshot y reaplica los registros posteriores |
| Q4 Top 20 Merger | El top de cada shard | Reaplica y publica el top global si ya tenía los `K` |
| Q5 Avg Partial | Cada batch recibido tal cual. Snapshot: suma, cantidad, marca de agua y total | Igual que el Q4 Word Counter |
| Q5 Avg Aggregator | El parcial de cada shard | Reaplica y publica el promedio si ya tenía los `K` |
| Q3 Vocabulary Join | Cada batch de vocabulario recibido, cada resultado confirmado y el EOF confirmado. Snapshot: vocabulario, palabras ya enviadas, marca de agua y total | Carga el snapshot, reaplica el tail y republica solo lo que no estaba confirmado |
| Q5 Filter | Los artículos retenidos, el promedio y la marca de "drenado" | Si había promedio y no había terminado de drenar, lo termina |
| Image Fetcher | El identificador de cada pedido cuyo resultado se publicó y confirmó. Las imágenes completas quedan en disco | No vuelve a descargar lo que ya publicó |
| Gateway | Apertura y cierre de cada sesión | Publica `ABORT` de las sesiones que quedaron abiertas (4.8) |

* **Límites:**
  * El log crece con la cantidad de batches. Con un dataset de 8 GB de entrada, el log de cada Q4 Word Counter llegaría al orden de 1 GB, y recuperar sería releerlo y decodificarlo entero. Con snapshot se carga la foto y se releen como máximo 100 entradas en Q4/Q5 o 1000 en Q3.
  * Las demás etapas no usan snapshot: su log es chico o una foto repetiría su contenido.
* **Alternativas descartadas:**
  * *Guardar el estado completo después de cada mensaje:* en Q3 habría que reescribir todo el vocabulario acumulado en cada batch.
  * *Un log único por componente:* borrar un cliente obligaría a compactarlo.
* **Implementación:** `common/wal` (log y snapshot), `common/walstage` (el orden de operaciones compartido) y `common/tombstone`. Q3, Q5 Filter e Image Fetcher usan `common/wal` directamente, con sus propios tipos de registro.

![Diagrama de secuencia de procesamiento con WAL](Diagramas/secuencia/secuencia%20wal-procesamiento.png)
*Figura 16 — Orden de operaciones al procesar un mensaje con WAL, confirms y ACK (fuente en [secuencia wal-procesamiento.puml](Diagramas/secuencia/secuencia%20wal-procesamiento.puml)).*

![Diagrama de secuencia de recuperación con WAL](Diagramas/secuencia/secuencia%20wal-recuperacion.png)
*Figura 17 — Recuperación al reiniciar una etapa con estado desde snapshot y WAL (fuente en [secuencia wal-recuperacion.puml](Diagramas/secuencia/secuencia%20wal-recuperacion.puml)).*

### 4.7. Publicación confiable: *confirms* y `ACK` al final

Cada etapa toma un mensaje de su cola de entrada, lo procesa y publica el resultado en su cola de salida. El `ACK` sobre la cola de entrada no significa "recibí el mensaje", sino "terminé de procesarlo, podés borrarlo". Para que eso sea cierto, el resultado tiene que estar ya en la cola de salida.

* **Falla que resuelve:** publicar a través del middleware (`common/middleware`, la capa del proyecto sobre la librería AMQP) retorna cuando el mensaje salió por el socket, no cuando RabbitMQ lo recibió. Si la etapa hace el `ACK` apenas publicó y cae en ese intervalo, el mensaje ya se borró de la cola de entrada y el resultado nunca llegó a la cola de salida: ese batch se pierde y nadie lo reprocesa.
* **Cómo funciona:**
  * Cada etapa procesa un mensaje de su cola de entrada en este orden:
    1. Guarda el mensaje en el WAL.
    2. Publica cada resultado en su cola de salida y espera que RabbitMQ confirme que lo recibió. Para eso los canales de publicación trabajan en modo *confirm*.
    3. Recién entonces envía el `ACK` del mensaje de entrada.
  * La confirmación va de RabbitMQ al productor y cubre el resultado en la cola de salida. El `ACK` va del consumidor a RabbitMQ y cubre el mensaje de la cola de entrada. Al enviar el `ACK` al final, nunca se borra un mensaje de entrada cuyos resultados no estén en la cola de salida.
  * Si RabbitMQ rechaza un mensaje o no lo confirma a tiempo, el worker se marca con error y se reinicia (4.3).
  * Si el worker cae en cualquier punto antes del `ACK`, RabbitMQ reentrega el mensaje de la cola de entrada y la etapa siguiente descarta lo que ya había recibido, por su `batch_id` (4.5). Un mensaje nunca se pierde, a lo sumo se repite. Como los repetidos se descartan, cada resultado le llega al cliente final exactamente una vez.
* **Configuración:** tiempo de espera de cada confirmación: 10 s.
* **Alternativas descartadas:** *publicar sin confirmaciones.* Deja el hueco de la falla de arriba: un mensaje de entrada borrado con un resultado que nunca llegó.
* **Implementación:** `common/middleware` (`CreateConfirmedQueueMiddleware` y `Connections.ConfirmedQueue`) y cada worker en el punto donde publica.

### 4.8. Liberación del estado de una consulta: `ABORT`, `COMPLETE` y tombstones

Cuando una consulta termina o se abandona, cada etapa tiene que liberar lo que guardó de ese cliente, en memoria y en su WAL. Pasa en dos casos: la sesión completó las cinco consultas, o el cliente o el Gateway cayeron y la sesión quedó cortada. El único que sabe que una sesión terminó es el Gateway, así que es quien avisa al resto.

* **Falla que resuelve:** sin liberar, la memoria y el WAL crecerían con cada consulta. Además, un mensaje atrasado o reentregado de un cliente que ya se liberó volvería a crear su estado y su WAL, y quedaría sin dueño para siempre.
* **Cómo funciona:**
  * **Aviso:** cuando la sesión de un cliente termina, el Gateway publica en el exchange de control un mensaje de texto plano, `COMPLETE <clientID>` si la sesión completó las cinco consultas o `ABORT <clientID>` si se cortó.
  * **Cola de control por réplica:** cada réplica con estado de procesamiento consume su propia cola, `control_<réplica>` (por ejemplo `control_q4_word_counter_1`), así que cada aviso les llega a todas. Las colas tienen nombre fijo y no son exclusivas: existen aunque la réplica esté caída, y el aviso queda esperando hasta que vuelve. El Gateway las declara al arrancar para todas las réplicas, así existen aunque alguna todavía no haya arrancado.
  * **Qué hace la réplica con el aviso**, igual para `ABORT` y `COMPLETE`:
    1. Agrega un tombstone del cliente.
    2. Descarta su estado en memoria. El Image Fetcher, además, cancela las descargas en curso de ese cliente.
    3. Borra su WAL.
    4. Envía el `ACK`.

    Si algún paso falla, la réplica se marca con error y se reinicia (4.3). Como no hubo `ACK`, RabbitMQ reentrega el aviso, y repetir los pasos no tiene efecto adicional.
  * **Tombstone:** una marca persistente que dice "este cliente ya terminó". Antes de procesar un mensaje, cada etapa busca el `clientID` entre sus tombstones: si está, lo descarta sin crear estado. Una etapa que cierra una consulta por sí misma, al emitir su resultado, también escribe el tombstone.
  * **TTL:** el `clientID` es único por sesión (`<gatewayID>_<uuid>`) y no se reutiliza, así que el tombstone solo tiene que cubrir el tiempo durante el cual todavía puede llegar un mensaje atrasado o reentregado de esa sesión. Cada tombstone guarda el momento en que se creó, y pasado el TTL se considera inexistente.
  * **Borrado:** cada vez que agrega un tombstone, la etapa descarta los vencidos y, si había alguno, reescribe el archivo con los vigentes. También lo hace al arrancar. El archivo solo crece cuando termina un cliente, así que su tamaño queda acotado a los clientes de la última hora. La versión nueva se escribe aparte y reemplaza a la anterior de una sola vez, de modo que una caída en el medio deja la anterior intacta.
  * Si el Gateway cae antes de avisar, al reiniciar publica `ABORT` de las sesiones que dejó abiertas (4.9).
* **Configuración:** `TOMBSTONE_TTL` (1 h), en cada etapa.
* **Límites:**
  * El TTL supone que pasada una hora ya no queda en RabbitMQ ningún mensaje de ese cliente. Si llegara uno, recrearía su estado y no habría quien lo libere.
* **Implementación:**
  * `common/control`: declaración de las colas y listener de los avisos.
  * `common/messageprotocol/inner/control.go`: formato del aviso.
  * `publishControl` en el Gateway.
  * `common/tombstone`: los tombstones se guardan en `tombstones.log`, con el formato del WAL (4.6), donde el campo `n` es el momento de creación, en segundos, y el cuerpo es el `clientID`.

### 4.9. Caída del cliente y del Gateway

Si el cliente o el Gateway al que estaba conectado caen, la consulta no se retoma: el cliente la empieza de nuevo como una sesión nueva, y el sistema libera lo que dejó la sesión anterior.

* **Falla que resuelve:** cuando se corta una sesión a mitad de camino hay estado de ese cliente repartido en todas las etapas, y el cliente puede haber escrito resultados parciales en disco. Sin un cierre explícito, ese estado quedaría sin dueño, y el cliente podría terminar con archivos incompletos o con resultados de dos intentos mezclados.
* **Cómo funciona:**
  * **Corte de la conexión:** cuando el cliente se desconecta, el Gateway da por terminada la sesión y publica `ABORT` (4.8). Si la consulta había terminado, publica `COMPLETE`.
  * **Caída del Gateway:** el Gateway registra en un WAL propio cada sesión que abre y cada una que cierra, y escribe el cierre después de publicar el aviso. Al arrancar, publica `ABORT` de las sesiones que figuran abiertas, antes de aceptar conexiones. Para que ese registro no crezca indefinidamente, cuando acumula muchas más entradas que sesiones abiertas se reescribe con solo las abiertas, de la misma forma que los tombstones (4.8).
  * **Reintento del cliente:** si la conexión falla, el cliente vuelve a pedir un Gateway a un Load Balancer y arranca una consulta nueva, con un `clientID` nuevo. Reintenta con *backoff* exponencial hasta agotar un tiempo máximo, y si un Load Balancer no responde, pasa al siguiente de la lista.
  * **Resultados del cliente:** cada intento escribe sus CSV e imágenes en un directorio temporal. Solo cuando la consulta termina completa los mueve a su ubicación definitiva, de una sola vez. Un intento cortado se descarta entero, así que nunca se mezclan resultados de dos intentos.
  * **Reinicio de cada componente:** los monitores reinician al Gateway y a los Load Balancers (4.3), que se pueden replicar porque no guardan estado. El cliente queda fuera del reinicio automático: es un programa que lanza el usuario, no un componente del sistema.
* **Configuración:** en el cliente, `MAX_RETRY_DURATION_SEC` (300 s) es el tiempo total que reintenta antes de abandonar. La espera entre intentos parte de 500 ms y se duplica hasta un máximo de 5 s.
* **Límites:** una consulta cortada se repite entera, aunque estuviera casi terminada.
* **Implementación:**
  * **Gateway:** el registro de sesiones vive en `sessions.log`, con el formato del WAL (4.6). Al arrancar, `abortLeftOpenSessions` lo recorre y publica el `ABORT` de cada sesión abierta. Al cerrar una sesión, `publishControl` publica el aviso.
  * **Cliente:** el reintento está en el bucle de `client/client.go`. En `client/writer.go`, cada intento escribe en un directorio `.tmp-attempt-*` que `Commit` mueve a su lugar y `Discard` borra. Al arrancar, `CleanupStaleAttempts` elimina los que haya dejado una ejecución anterior.

### 4.10. Apagado ordenado

Todos los procesos del sistema capturan `SIGTERM` y `SIGINT`. Al recibirlas no terminan en seco: dejan de tomar trabajo nuevo, terminan lo que tienen en curso y cierran sus recursos, de modo que el estado en disco y en RabbitMQ queda consistente y el proceso puede volver a arrancar normalmente.

* **Falla que resuelve:** un proceso que termina en el medio de lo que hacía deja trabajo a medias: un mensaje tomado de la cola y no confirmado, un registro del WAL a medio escribir. Esas situaciones se recuperan (4.6, 4.7), pero es mejor no generarlas cuando el proceso puede avisar que se va.
* **Cómo funciona:**
  1. Al recibir la señal, el proceso cancela un contexto raíz del que depende todo lo que tiene en marcha.
  2. Deja de consumir mensajes de RabbitMQ y de aceptar conexiones nuevas.
  3. Termina el mensaje en curso. Lo que no llegó a confirmar lo reentrega RabbitMQ.
  4. Cierra canales, sockets y archivos.

  En el cliente, el intento en curso se cancela y se descarta su directorio temporal (4.9).
* **Límites:** `SIGKILL` no se puede capturar, así que el apagado ordenado no reemplaza a la recuperación con WAL.
* **Implementación:** `common/shutdown` cancela el contexto al recibir la señal, y cada componente lo usa para cerrarse. Algunos (Gateway, Load Balancer, Q3 e Image Fetcher) capturan la señal directamente con la librería estándar, con el mismo efecto.

---

## 5. Validación, pruebas de caos y comparación de performance

### 5.1. Validación funcional contra el notebook de referencia

Cada corrida se valida con `scripts/comparar.py` contra el notebook de Kaggle que da el enunciado (`scripts/analisis_cliente.ipynb`, que se ejecuta con `scripts/notebook.sh`). El comparador revisa cada consulta por separado:

* **Q1, Q3 y Q5:** las filas tienen que coincidir exactamente, comparadas como conjunto, sin depender del orden.
* **Q4:** el top 20 tiene que coincidir. Si difiere el orden pero solo dentro de empates, lo informa aparte.
* **Q2:** cada fila obtenida tiene que pertenecer a la selección esperada y no puede haber duplicados.

### 5.2. Simulador de fallas (Chaos Monkey)

`scripts/simular_fallas.py` inyecta caídas con `SIGKILL` mientras los clientes procesan el dataset. Nunca mata a RabbitMQ, a los clientes ni a los Gateways, salvo en el escenario que los prueba a propósito. Siempre deja a salvo a un monitor que no es el líder, así que nunca caen todos los monitores a la vez, y el líder sí puede caer. Acepta los filtros `--only` y `--exclude`, por prefijo de nombre.

* **`random`:** cada `--interval` segundos mata un contenedor elegido al azar entre las etapas, los Load Balancers y los monitores. Con `--only monitor_` las caídas se concentran en los monitores, y sirve para ver las elecciones de líder (4.4).
* **`catastrophe`:** mata a todos los contenedores elegibles a la vez, para probar la recuperación masiva: todas las etapas reconstruyéndose desde su WAL, los mensajes reentregados por RabbitMQ y los reinicios simultáneos.
* **`client-gateway`:** mata un cliente y lo vuelve a levantar a los 10 s, y después mata un Gateway en plena transferencia. Prueba el reintento del cliente y la liberación de las sesiones abiertas (4.9).

En los tres escenarios el criterio de éxito es el mismo: los resultados finales de cada cliente tienen que seguir coincidiendo con el notebook (5.1).

### 5.3. Comparación de performance contra Escalabilidad

Se compara cuánto tarda el sistema de punta a punta en la entrega anterior, Escalabilidad, y en esta versión con tolerancia a fallas. Ambas corren sin fallas, con el mismo dataset (16,60 GiB, 3 clientes, 1.343 imágenes en Q2) y la misma topología: tres clientes y tres réplicas por etapa. La diferencia entre las dos es lo que cuesta la tolerancia a fallas y el control de cuota de Q2 en tiempo de ejecución.

La medición la automatiza `scripts/performance.py`. Por cada versión levanta el sistema desde cero, toma el tiempo desde que arrancan los clientes hasta que todos terminan sin error, y repite eso tres veces. Se repite porque Q2 descarga imágenes de Wikimedia y esa parte varía con la red de una corrida a otra. Entre corridas se limpian los volúmenes y los resultados, para que ninguna parta con estado de la anterior.

En la tabla, el promedio es el de las tres corridas y la diferencia es la de esta versión respecto de Escalabilidad. También se muestran el mínimo, el máximo, el tiempo de cada corrida y la tasa de éxito en Q2.

| Versión | Topología | Promedio (s) | Diferencia con Escalabilidad | Mín / Máx (s) | Corridas (s) | Éxito Q2 |
| :--- | :--- | ---: | ---: | :---: | :--- | :--- |
| Escalabilidad | 3 clientes, 3 réplicas por etapa, 1 Load Balancer | 275,41 | base | 270,43 / 282,17 | 270,43 · 273,64 · 282,17 | 86,0% · 85,5% · 85,3% |
| Tolerancia | 3 clientes, 3 réplicas por etapa, 3 Load Balancers, 3 monitores | 1491,96 | +441,7% | 1478,65 / 1508,42 | 1478,65 · 1488,80 · 1508,42 | 99,8% · 99,9% · 99,9% |

La diferencia tiene dos orígenes:

* **Q2 respeta las cuotas de Wikimedia y descarga casi el 100 %.** Wikimedia limita la concurrencia y las ráfagas para clientes (unas 3 descargas simultáneas). En Escalabilidad, los fetchers disparaban múltiples descargas en paralelo sin control global: completaban en ~4,5 min, pero saturaban el servicio externo y perdían alrededor del 14,4 % de las imágenes (~193 fallos por corrida). Atendiendo a esto, hoy cada fetcher usa un único descargador (máximo 3 en vuelo entre las 3 réplicas) y se turnan por reloj para iniciar a lo sumo 1 descarga por segundo en total. Ese ritmo fija un piso de ~1.343 s (~22,4 min) para las 1.343 imágenes —alrededor del 90 % del tiempo total (~24,9 min), mientras que el resto de las consultas termina mucho antes—, pero elimina los errores `429` y eleva la cobertura al 99,8–99,9 % (los únicos 2 fallos constantes son `http_404` reales en Wikimedia). Esta parte de la diferencia responde al ajuste de calidad de Q2, no al costo de la tolerancia.
* **El costo propio de la tolerancia.** Cada etapa con estado guarda en disco lo que recibe antes de procesarlo (`fsync`), espera la confirmación de RabbitMQ antes de cada `ACK` y revisa si cada mensaje es repetido o de un cliente que ya terminó. Es trabajo por mensaje que Escalabilidad no hacía. El tiempo de recuperación tras una caída no entra en la tabla, porque la medición es sin fallas.

---

## 6. Conclusiones

El sistema tolera la caída de cualquier contenedor propio: los resultados que recibe cada cliente son los mismos que sin fallas, y le llegan exactamente una vez. No lo logra un mecanismo solo, sino cuatro que se apoyan entre sí. El Gateway numera los batches, así cada etapa puede descartar repetidos. Cada etapa con estado guarda en disco lo que recibe, para reconstruirse al reiniciar. Cada etapa publica con confirmación antes de hacer `ACK`, y así no se pierde nada entre la cola de entrada y la de salida. Y cuando una consulta termina o se abandona, se libera lo que dejó.

**Decisiones y trade-offs**

Varias decisiones fueron un compromiso entre simplicidad y completitud. Cuando la opción simple alcanzaba, la elegimos, y solo sumamos complejidad donde el problema lo exigía:

* **Numerar los batches en el Gateway.** Es el único componente que ve todo lo que manda un cliente, así que puede numerar de corrido. Con eso alcanzó una marca de agua en vez de guardar cada ID visto, y la barrera de EOF entre réplicas dejó de hacer falta. Es la decisión que más simplificó el sistema, a cambio de que cada etapa tenga que producir la misma salida para la misma entrada.
* **Rehacer la consulta entera cuando algo corta la sesión.** Retomarla a mitad de camino hubiera ahorrado trabajo, pero obligaba a saber qué batches ya se procesaron en cada etapa. Preferimos repetir la consulta y liberar lo que quedó, a cambio de que un corte tarde en recuperarse.
* **Bully para el líder de los monitores, y no un anillo.** Con tres nodos el anillo no aporta nada y hay que rearmarlo cada vez que uno cae. Bully es simple y tolera la caída de dos de tres.
* **Un registro del WAL por cada batch.** Cada batch se guarda, se deduplica y se confirma por separado, así que después de una caída se sabe con exactitud cuáles ya estaban. Agrupar varios en un registro reduciría las escrituras a disco, pero no permitiría saber cuáles del grupo se tenían. El costo es una escritura por batch, y que una caída entre guardar y confirmar reprocese ese batch. Como los repetidos se descartan, no afecta el resultado.
* **Snapshot solo donde hacía falta.** El WAL solo habría bastado por simplicidad, pero en Q3, Q4 y Q5 el log crece con el dataset y recuperar sería releerlo entero.
* **Healthcheck por consulta del monitor.** Los contenedores son pasivos y cada uno decide cuándo dejar de responder ante un error. A cambio, el monitor solo detecta procesos que cayeron o se marcaron con error, no los que quedaron colgados sin fallar.
* **RabbitMQ sin persistencia.** El enunciado supone que no cae, así que la persistencia no aporta tolerancia dentro del alcance. Evitarla nos ahorra la escritura a disco de cada mensaje.
* **Q3 Vocabulary Join y Q4 Top 20 Merger como cuellos de botella.** Mientras uno está caído, esa parte de la consulta espera. Lo aceptamos porque su trabajo por cliente es menor que el de las etapas que procesan el volumen de artículos, y porque la detección y el reinicio llevan del orden de segundos (4.3), poco frente a la duración de una consulta. Replicarlos habría exigido coordinar a las réplicas entre sí, una complejidad que no se justificaba.

**Qué quedó por mejorar**

* **Que el cliente retome la consulta.** Hoy un corte la repite entera. Retomarla exigiría que el cliente y las etapas acuerden desde qué batch seguir.
* **Replicar los cuellos de botella.** Si el Merger o un Join llegaran a limitar el tiempo total, habría que replicarlos o repartirlos, y eso reabre el problema de coordinar entre réplicas que la numeración de batches evitó.
