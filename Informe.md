# Informe de Arquitectura — Wikipedia Article Analysis

**Materia:** Sistemas Distribuidos I (75.74 / TA050) — TP Tolerancia a Fallas  
**Integrantes:** Arian Jarmolinski, Nicolás Podestá y Gabriel Re

---

## 1. Introducción

Este informe describe la arquitectura del sistema distribuido que desarrollamos para analizar grandes volúmenes de artículos de Wikipedia en inglés y francés. El sistema permite que varios clientes envíen sus datasets en simultáneo y ejecuta cinco consultas en paralelo sobre cada conjunto de datos, manteniendo estrictamente aisladas las sesiones y sus resultados:

* **Q1 (Artículos históricos en inglés):** URL y fecha de modificación de los artículos en inglés modificados hasta 2020 inclusive.
* **Q2 (Biografías con imagen):** nombre, URL e imagen descargada desde Wikimedia para los artículos hasta 2020 que incluyan una sección *biography* o *biographie*.
* **Q3 (Vocabulario compartido):** palabras distintas que aparecen tanto en abstracts en inglés como en francés.
* **Q4 (Top 20 de palabras):** las 20 palabras más frecuentes en los abstracts (en minúsculas, sin stopwords ni tokens puramente numéricos, contando cada término una única vez por abstract).
* **Q5 (Artículos recientes extensos):** URL y cantidad de palabras del abstract de los artículos desde 2021 que superan el promedio histórico (hasta 2020), calculado con el mismo criterio de conteo que Q4.

---

## 2. Vista general, flujo de datos y despliegue

### 2.1. Contexto del sistema

Desde el punto de vista más general, cada usuario aporta sus archivos locales de Wikipedia en inglés y francés y recibe los resultados en CSV junto con las imágenes descargadas. La única dependencia externa es la **API de Wikimedia**, a la cual el sistema consulta por HTTPS para obtener las imágenes de Q2.

```mermaid
flowchart LR
    usuario["Usuario (Consulta su propio dataset)"]
    sistema["Wikipedia Article Analysis (Responde Q1 a Q5 sobre artículos de Wikipedia)"]
    wikimedia["API de Wikimedia (Sistema externo: provee las imágenes)"]

    usuario -- "Envía su dataset y recibe los resultados" --> sistema
    sistema -- "Obtiene imágenes de artículos (HTTPS)" --> wikimedia
```

*Figura 1 — Diagrama de contexto C4 (fuente PlantUML en [01-contexto.puml](Diagramas/C4Model/01-contexto.puml)).*

### 2.2. DAG

Cuando un cliente se conecta al `Gateway` asignado, este le genera un `clientID` único combinando su propio id y un UUID (`<gatewayID>_<uuid>`), de modo que el id no colisiona nunca aunque un Gateway se reinicie y vuelva a recibir clientes. A medida que llegan los batches de artículos por TCP, el Gateway asigna un `batch_id` correlativo (`1, 2, ..., T`) y envia a cada querie únicamente las columnas necesarias:

* Hacia **Q1** (`article_dates`) envía solo idioma, URL y fecha de modificación.
* Hacia **Q2** (`article_sections`) envía los metadatos del artículo, sus secciones y la referencia de imagen.
* Hacia el **Tokenizer** (`abstracts`) envía idioma, URL, fecha y texto del abstract.

A partir del Tokenizer el flujo se abre en tres ramas que alimentan **Q3** (`vocabulary_<i>`), **Q4** (`word_counts_<i>`) y **Q5** (`historical_counts_<i>` para artículos hasta 2020 y `recent_articles` para artículos desde 2021). Todas las consultas terminan publicando sus resultados en la cola de results del Gateway que atiende a ese cliente (`results_<gatewayID>`), etiquetados con `clientID`, para que el Collector los reenvíe por el socket TCP correspondiente a medida que van llegando.

El grafo completo se encuentra en [tp-disenio-dag.mmd](Diagramas/DAG/tp-disenio-dag.mmd).

### 2.3. Despliegue y contenedores

Todo el sistema corre en contenedores Docker sobre una red interna administrada con Docker Compose (generada con `generar-compose.sh`, permitiendo variar la cantidad de réplicas de cada etapa). En nuestra configuración estándar de evaluación corremos 3 clientes concurrentes, 3 load balancers, 3 gateways, 3 monitores, RabbitMQ y 3 réplicas por etapa escalable.

![Diagrama de despliegue](Diagramas/Despliegue/Despliegue.png)
*Figura 2 — Vista de despliegue del sistema (pendiente de actualizar en `Diagramas/Despliegue/` para incluir los contenedores `monitor_*`, las réplicas de `load_balancer_*` y los volúmenes persistentes `/data` de cada worker).*

En términos de almacenamiento y recursos, cada proceso stateful monta su propio volumen persistente en `/data` para guardar su WAL: esto incluye a los Gateways (`open_sessions`), `q1_filter`, `q2_filter`, `q2_image_fetcher` (que además guarda caché temporal de imágenes), `q3_vocabulary_join`, `q4_word_counter`, `q4_top20_merger`, `q5_avg_partial`, `q5_avg_aggregator` y `q5_filter`. Los monitores son los únicos contenedores que montan `/var/run/docker.sock`, y lo hacen únicamente para disparar reinicios cuando un nodo deja de responder a los pings UDP.

### 2.4. Paquetes

El proyecto está implementado en Go, separando cada binario ejecutable en su propio directorio bajo `golang/src/` y concentrando todo el código común en `golang/src/common/` para evitar código duplicado:

![Diagrama de paquetes](Diagramas/Paquetes/diagrama-paquetes..png)
*Figura 3 — Dependencias entre aplicaciones y paquetes compartidos (fuente editable en [diagrama-paquetes.mmd](Diagramas/Paquetes/diagrama-paquetes.mmd); pendiente actualizar para reflejar `monitor/` y los nuevos paquetes de tolerancia en `common/`).*

Los binarios se agrupan por responsabilidad:

* **Borde y clientes (`client/`, `loadbalancer/`, `gateway/`):** lectura de Parquet, escritura atómica de resultados, balanceo *round-robin*, sesiones TCP y recolección de salidas.
* **Procesamiento (`tokenizer/`, `q1filter/`, `q2filter/`, `q2imagefetcher/`, `q3vocabularyjoin/`, `q4wordcounter/`, `q4top20merger/`, `q5avgpartial/`, `q5avgaggregator/`, `q5filter/`):** cada etapa corre como proceso independiente conectado por RabbitMQ.
* **Monitoreo (`monitor/`):** servicio dedicado que ejecuta el algoritmo **Bully** para elección de lider, verifica nodos por UDP y reinicia contenedores caídos.
* **Paquetes compartidos (`common/`):** middleware sobre RabbitMQ (`middleware`, `resultpublisher`), protocolos y contratos (`messageprotocol`, `article`, `result`), utils base (`config`, `logger`, `shutdown`) y los bloques de confiabilidad: `healthcheck` (pings UDP), `wal` y `walstage` (persistencia en disco, deduplicación y recovery), `watermark` (seguimiento de `batch_id`s fuera de orden), `batchshard` (particionamiento `batch_id mod R`), `control` (canal fanout `COMPLETE`/`ABORT`) y `tombstone` (tombstones persistentes con TTL).

Para la comunicación separamos el canal externo del interno: entre cliente, Load Balancer y Gateway usamos **TCP con framing binario propio** (`common/messageprotocol/external`, validando bytes leídos y escritos ante lecturas o escrituras parciales), mientras que entre procesos internos sobre RabbitMQ usamos **JSON** (`common/messageprotocol/inner`), lo que facilita inspeccionar mensajes en cola y registros del WAL. Cada etapa configura su propia ventana de `prefetch` (`4` en los filtros y fetchers de Q1/Q2 y `20` en Tokenizer, Q3, Q4 y Q5, más un prefetch dedicado en la cola de resultados del Gateway) para aprovechar el paralelismo del broker.

---

## 3. Diseño interno: ingreso y consultas

### 3.1. Ingreso, balanceo y manejo de sesiones

Antes de enviar datos, el cliente consulta la lista de `Load Balancers` configurados en `LOAD_BALANCERS`, recibe la dirección de un `Gateway` asignado por *round-robin* y abre una conexión TCP directa con ese Gateway. A partir de ese punto, todo el tráfico circula por ese socket. Replicamos el `Load Balancer` (`load_balancer_0..N`, también monitoreados por healthcheck) para evitar un punto único de falla: si uno no responde, el cliente rota automáticamente al siguiente, duplicando el tiempo de espera antes de volver a intentar, hasta un tope máximo. Ante una falla corta se recupera rápido, y si el sistema está reiniciando contenedores, no lo bombardea con reintentos.

![Diagrama de robustez del ingreso](Diagramas/Robustez/Diagrama-robustez-ingreso.png)
*Figura 4 — Robustez del ingreso de clientes y ciclo de vida de la sesión (fuente en [Diagrama-robustez-ingreso.mmd](Diagramas/Robustez/Diagrama-robustez-ingreso.mmd)).*

Dentro de cada Gateway, una goroutine lee los batches del cliente, los publica en RabbitMQ con *publisher confirms* y devuelve un `ACK` por TCP recién cuando el broker confirmó la publicación. En paralelo, el `Collector` consume `results_<gatewayID>` y deriva cada mensaje a la goroutine emisora (`runSender`) de la sesión correspondiente, evitando que un cliente lento bloquee la cola compartida del Gateway. Cada resultado entregado requiere un `ACK` de aplicación por TCP, asegurando que el cliente lo escribió en disco antes de que el Gateway confirme el mensaje en RabbitMQ. Cuando el cliente termina de enviar artículos manda `EndOfRecords`, pero la conexión sigue abierta hasta que las cinco consultas cierran y el Gateway le envía el `EndOfRecords` de salida.

Como decisión de diseño, si un cliente se desconecta o se cae el Gateway al que estaba conectado, no intentamos retomar la sesión a mitad de camino: el cliente vuelve a iniciar la consulta desde cero con una sesión nueva, y el sistema descarta la sesión anterior. Para garantizar entrega **exactly-once** al usuario y no dejar datos huérfanos en los workers, nos apoyamos en dos mecanismos:

* **Escritura de resultados y reintento en el cliente:** cada intento escribe todos los CSV e imágenes dentro de un subdirectorio temporal (`.tmp-attempt-<id>`). Si la conexión se corta o el cliente se reinicia, descarta el intento incompleto (y al arrancar siempre limpia directorios temporales huérfanos con `CleanupStaleAttempts`), vuelve a pedir un Gateway al Load Balancer y reintenta con una nueva sesión. Recién cuando recibe el `EndOfRecords` final y verifica que todas las imágenes de Q2 están completas, guarda los archivos definitivos.
* **Registro de sesiones abiertas en el Gateway (`open_sessions`):** cada Gateway persiste en un WAL local cada apertura (`kindSessionOpened`) y cierre (`kindSessionClosed`) de sesión. Si un Gateway se cae con clientes conectados, al reiniciarse lee ese archivo y publica automáticamente `ABORT` para todas las sesiones que habían quedado abiertas, disparando la limpieza de los datos huérfanos en todos los workers.

### 3.2. Cierre de consultas por `batch_id` y deduplicación

En lugar de coordinar el cierre con barreras entre réplicas de una misma etapa, aprovechamos el mismo id correlativo (`batch_id` `1..T`) que usamos para deduplicar:

* El Gateway numera cada batch de entrada de `1` a `T` y, al recibir `EndOfRecords`, conoce el total exacto `total_batches = T`.
* Cada etapa intermedia emite **exactamente un mensaje por cada `batch_id` recibido** (incluso si el resultado filtrado quedó vacío).
* Quien cierra la consulta o partición (el Gateway o un worker stateful) solo necesita conocer `T` y llevar registro de los `batch_id`s procesados (mediante `batchTracker` o `common/watermark`). En cuanto completó todos los `1..T`, cierra sin importar si el EOF arribó antes que un batch retrasado ni si algún batch llegó repetido.
* Gracias a esto, las réplicas de una misma etapa stateless no necesitan coordinarse entre sí para cerrar: cuando una réplica de `tokenizer` recibe `AbstractsEOF(total_batches)` de la cola `abstracts`, reenvía ese EOF con `total_batches` a todos los shards de Q3, Q4 y Q5 (esperando *publisher confirms* antes de hacer `ack`). Si otro `tokenizer` todavía tiene un batch en proceso de envío, los shards igual esperan a completar `1..T` antes de cerrar.

### 3.3. Recorrido consulta por consulta

![Diagrama de robustez general](Diagramas/Robustez/Diagrama-robustez-general.png)
*Figura 5 — Vista general de robustez del pipeline completo (fuente en [Diagrama-robustez-general.mmd](Diagramas/Robustez/Diagrama-robustez-general.mmd)).*

#### Q1 — Artículos históricos en inglés

![Diagrama de robustez de Q1](Diagramas/Robustez/DIagrama-robustez-q1.png)
*Figura 6 — Robustez de Q1 (fuente en [DIagrama-robustez-q1.mmd](Diagramas/Robustez/DIagrama-robustez-q1.mmd)).*

Las réplicas de `q1_filter` compiten sobre la cola compartida `article_dates` (`Q1_PREFETCH=4`). Para cada batch filtran los artículos con idioma `"en"` y año de modificación $\le 2020$, y publican un mensaje de resultados con el mismo `batch_id` hacia `results_<gatewayID>` (incluso si no hubo coincidencias). El Gateway registra `q1Batches` al recibir `EndOfRecords` del cliente —sin necesidad de enviar un EOF a `article_dates`— y cierra Q1 mediante su `batchTracker` en cuanto recibió y deduplicó todos los batches `1..T`.

#### Q2 — Biografías históricas y descarga de imágenes

![Diagrama de robustez de Q2](Diagramas/Robustez/DIagrama-robustez-q2.png)
*Figura 7 — Robustez de Q2 (fuente en [DIagrama-robustez-q2.mmd](Diagramas/Robustez/DIagrama-robustez-q2.mmd)).*

Q2 se divide en dos etapas para evitar consultas a Internet sobre artículos que no cumplen el filtro. Primero, las réplicas de `q2_filter` consumen `article_sections` en cola compartida, seleccionan los artículos hasta 2020 con sección *biography* o *biographie* y les asignan un `request_id` determinístico derivado del `batch_id` y la posición dentro del batch. Por cada batch, el filtro envía los pedidos de descarga hacia los `q2_image_fetcher` y publica un manifiesto de batch hacia el Gateway indicando exactamente qué `request_id` pertenecen a ese `batch_id`. De este modo el Gateway cierra Q2 cuando recibió todos los manifiestos `1..T` y todas las imágenes declaradas en ellos (o el aviso de que no se pudo descargar).

![Diagrama de actividad de Q2](Diagramas/actividad/actividad%20q2.png)
*Figura 8 — Flujo interno de descarga y publicación en Q2 (fuente en [actividad q2.puml](Diagramas/actividad/actividad%20q2.puml); pendiente actualizar las notas de cierre para reflejar los manifiestos en el Gateway).*

Como la descarga depende de una API externa pública sujeta a latencias y cuotas de uso, en `q2_image_fetcher` aplicamos tres criterios clave:

* Cada fetcher ejecuta un pool acotado de Download workers concurrentes (`Q2_DOWNLOAD_WORKERS=3`, `Q2_MAX_PENDING_REQUESTS=4`) y un publicador dedicado que fragmenta cada imagen en chunks de 64 KB.
* Ante respuestas `HTTP 429` o errores transitorios de red/servidor, el Download worker respeta el encabezado `Retry-After` de Wikimedia (o aplica un retardo de reintento), verifica que el presupuesto de tiempo restante alcance antes de reintentar y valida que el cuerpo descargado no esté vacío ni truncado respecto a `Content-Length`.
* Los pedidos se rutean por `hash(clientID, requestID) % N` hacia `image_downloads_<i>`. Elegimos este particionamiento por imagen frente a una cola compartida por dos motivos: primero, permite que cada fetcher mantenga en su volumen local una **caché de imágenes descargadas y un WAL de salidas confirmadas**, evitando volver a descargar de Wikimedia si un filtro o fetcher se reinicia y se reentrega una request; segundo, garantiza que nunca haya dos fetchers enviando chunks de la misma `requestID` en paralelo (lo que intercalaría los números de secuencia `seq` en el receptor). Como el hash incluye `requestID` y no solo `clientID`, la carga se reparte de forma pareja entre todos los fetchers.

![Diagrama de secuencia de Q2](Diagramas/secuencia/secuencia%20q2-entrega-imagen-chunks.png)
*Figura 9 — Secuencia de descarga y entrega fragmentada por chunks en Q2 (fuente en [secuencia q2-entrega-imagen-chunks.puml](Diagramas/secuencia/secuencia%20q2-entrega-imagen-chunks.puml)).*

#### Q3 — Intersección de vocabulario (inglés y francés)

![Diagrama de robustez de Q3](Diagramas/Robustez/DIagrama-robustez-q3.png)
*Figura 10 — Robustez de Q3 (fuente en [DIagrama-robustez-q3.mmd](Diagramas/Robustez/DIagrama-robustez-q3.mmd)).*

El `Tokenizer` normaliza cada abstract (minúsculas, remoción de stopwords y de tokens puramente numéricos) y particiona las palabras con hash determinístico hacia `vocabulary_0..K-1`. De este modo todas las apariciones en inglés y francés de una misma palabra llegan siempre al mismo `q3_vocabulary_join`, sin necesidad de un nodo central que cruce vocabularios. Por cada batch recibido, el Tokenizer publica un mensaje (aunque vacío) en todos los shards.

Cada `q3_vocabulary_join` mantiene por cliente el conjunto de palabras vistas en cada idioma y, ni bien una palabra aparece en ambos idiomas, la incluye en el resultado de ese `(join_id, batch_id)` para emitirla en streaming sin esperar al final de la entrada. El Gateway deduplica los resultados de Q3 por `(join_id, batch_id)` y cierra la consulta al recibir el EOF de los $K$ joins. Internamente, cada join cierra cuando su `watermark` completa todos los batches `1..total_batches`.

#### Q4 — Top 20 de palabras más frecuentes

![Diagrama de robustez de Q4](Diagramas/Robustez/DIagrama-robustez-q4.png)
*Figura 11 — Robustez de Q4 (fuente en [DIagrama-robustez-q4.mmd](Diagramas/Robustez/DIagrama-robustez-q4.mmd)).*

Con el mismo particionamiento sobre las palabras, el `Tokenizer` envía a cada shard `word_counts_<i>` los conteos por batch (cuántos abstracts del batch contienen cada término). Cada `q4_word_counter` acumula frecuencias de su partición disjunta y, cuando completa `1..total_batches`, calcula su top 20 local y lo envía a `q4_top20_merger`. Alcanza con enviar los 20 mejores de cada shard porque cualquier palabra fuera del top 20 local ya tiene al menos veinte palabras por delante en su propia partición y nunca podría ingresar al top 20 global. El `Merger` deduplica los parciales por `shard_id` y, cuando recibió los de todos los shards, publica el top 20 definitivo aplicando el desempate determinístico (por palabra ascendente) y el EOF de Q4 hacia el Gateway.

#### Q5 — Artículos recientes por encima del promedio histórico

![Diagrama de robustez de Q5](Diagramas/Robustez/DIagrama-robustez-q5.png)
*Figura 12 — Robustez de Q5 (fuente en [DIagrama-robustez-q5.mmd](Diagramas/Robustez/DIagrama-robustez-q5.mmd)).*

Q5 divide el trabajo en dos caminos paralelos que convergen en `q5_filter`:

* **Rama histórica ($\le 2020$):** el `Tokenizer` distribuye los conteos de palabras de artículos históricos entre las réplicas de `q5_avg_partial` usando `common/batchshard` (`batch_id mod R`). Elegimos particionamiento determinístico por `batch_id` (en lugar de cola compartida) porque `q5_avg_partial` acumula suma y cantidad en su WAL local: para que una reentrega no sume dos veces el mismo batch, el mismo `batch_id` siempre debe caer en la misma réplica. Cada parcial suma palabras y artículos (nunca promediamos promedios parciales) y, al completar su subconjunto de batches para `total_batches`, envía `(sum, count)` a `q5_avg_aggregator`. Cuando el aggregator reúne todos los shards, calcula el promedio global y lo difunde por el exchange fanout `q5_average` a todas las réplicas de `q5_filter`.
* **Rama reciente ($\ge 2021$):** los artículos recientes van a la cola compartida `recent_articles`, consumida por todas las réplicas de `q5_filter`. Si el promedio todavía no llegó, el filtro persiste los batches en su WAL en disco para no acumularlos en RAM; en cuanto recibe el promedio por `q5_average`, drena los batches retenidos, filtra los que superan el promedio y publica un resultado por `batch_id` (aunque vacío) hacia el Gateway. Los batches que llegan después del promedio se filtran y publican directamente. Igual que en Q1, el Gateway ya conoce `abstractBatches` y cierra Q5 por `batchTracker` sin necesidad de esperar EOFs de `q5_filter`.

![Diagrama de actividad de Q5 Filter](Diagramas/actividad/actividad%20q5-filter.png)
*Figura 13 — Manejo de candidatos retenidos y llegada del promedio en `q5_filter` (fuente en [actividad q5-filter.puml](Diagramas/actividad/actividad%20q5-filter.puml); pendiente actualizar el cierre por `batch_id`).*

![Diagrama de secuencia de Q5](Diagramas/secuencia/secuencia%20q5-promedio.png)
*Figura 14 — Convergencia del cálculo del promedio global y el filtrado de recientes en Q5 (fuente en [secuencia q5-promedio.puml](Diagramas/secuencia/secuencia%20q5-promedio.puml)).*

---

## 4. Persistencia, recuperación y monitoreo

### 4.1. Persistencia de estado y control de duplicados (WAL)

Los workers stateless (`tokenizer`, `q1_filter`, `q2_filter`) pueden caerse y reiniciarse en cualquier momento: como hacen `ack()` en RabbitMQ **después** de recibir el *publisher confirm* de todas sus salidas, cualquier mensaje vuelve a la cola y lo procesa otra réplica. Si llegaron a publicar algo antes de caer y se reenvía el mismo `batch_id`, el receptor siguiente lo deduplica.

En los workers con estado acumulado entre batches (`q3_vocabulary_join`, `q4_word_counter`, `q4_top20_merger`, `q5_avg_partial`, `q5_avg_aggregator`, `q5_filter` y `q2_image_fetcher`) reconstruimos el estado al reiniciar mediante `common/wal`:

* **Formato:** cada registro en disco se graba como `[4B tamaño][1B kind][8B key/n][body]`, seguido de `file.Sync()` (`fsync`) antes de modificar el estado en memoria y antes del `ack()` a RabbitMQ. Si una escritura falla a la mitad, el log trunca al último offset válido y reintenta. Al reiniciar, `scan()` lee los registros completos y trunca cualquier cola incompleta (`Truncate` + `Sync`) dejada por un `SIGKILL` a mitad de escritura.
* **Cierre seguro y marcas post-envío:**
  * En `common/walstage` (compartido por `q4_word_counter`, `q4_top20_merger`, `q5_avg_partial` y `q5_avg_aggregator`), tanto los batches de datos como el `EOF(total_batches)` se persisten en el WAL como `kindInput` antes de aplicarse. Si el proceso cae **después** de persistir el último mensaje que cierra al cliente pero **antes** de emitir el resultado, durante el arranque `Recover()` detecta `result.closed != nil && !result.emitted` y completa la emisión automáticamente para que el cierre nunca se pierda.
  * Una vez confirmada la publicación, `walstage` graba la marca **`kindEmitted`** en el WAL, agrega el tombstone y elimina el WAL del cliente. Así, si el proceso muere justo después de emitir y antes de borrar el archivo o hacer `ack()`, al reiniciar ve `result.emitted == true` y no vuelve a emitir duplicados, completando solo la limpieza.
  * Aplicamos el mismo patrón en las etapas con WAL específico: `q3_vocabulary_join` usa un WAL incremental con `kindQ3Input`, `kindQ3ResultConfirmed` y `kindQ3EOFConfirmed` (reenviando al recuperar solo los resultados no confirmados y el EOF si faltaba); `q5_filter` registra `kindArticles`, `kindAverage` y, tras confirmar los batches retenidos, escribe **`kindDrained`**; y `q2_image_fetcher` persiste en un WAL cada descarga ya publicada y confirmada junto con los archivos cacheados en disco.

### 4.2. Liberación de recursos: canal `COMPLETE` / `ABORT` y `tombstones`

Para evitar que queden archivos o estructuras en RAM cuando una consulta termina o cuando un cliente se desconecta a mitad de camino, combinamos dos mecanismos:

1. **Exchange fanout de control (`common/control`):** cuando una sesión del Gateway finaliza (ya sea por completar las cinco consultas o por corte/reinicio), el Gateway publica `COMPLETE` o `ABORT` con el `clientID` en un exchange fanout con *publisher confirms*. Cada réplica de cada filtro y worker stateful tiene su propia cola con nombre bindeada a ese exchange (predeclarada desde el Gateway para que no se pierdan avisos si una réplica estaba reiniciando), garantizando que el aviso llegue a **todas** las réplicas.
2. **Tombstone persistentes (`common/tombstone`):** al recibir `COMPLETE` o `ABORT` (o al emitir su salida final), cada worker persiste el `clientID` en `tombstones.log` (con `fsync`), libera la memoria de ese cliente y borra el directorio de su WAL en disco (en `q2_image_fetcher`, además, cancela descargas HTTP en curso y limpia la caché de esa sesión). Si luego arriba un mensaje rezagado o reentregado de ese `clientID` desde RabbitMQ, la tombstone hace que se descarte inmediatamente sin recrear estado ni WAL. Las tombstones expiran por TTL (`TOMBSTONE_TTL=1h`) y se compactan automáticamente para acotar el tamaño del archivo.

### 4.3. Detección de fallas, algoritmo Bully y reinicio automático

Para detectar y reiniciar procesos caídos, desplegamos un grupo de monitores:

* **Desacoplamiento del plano de datos:** los monitores corren en contenedores livianos propios, separados de los workers para que la carga de procesamiento no interfiera con el monitoreo ni el consenso.
* **Verificación activa por UDP (`common/healthcheck`):** todos los servicios monitoreados (workers, tokenizers, gateways, load balancers y los propios monitores) exponen un responder UDP en el puerto `9090`. Ante cada `PING` con *nonce* único del monitor líder, responden `PONG` con el mismo *nonce* solo si están sanos. Si un worker sufre un error interno irrecuperable (por ejemplo, falla persistente en el WAL o publicación), invoca `healthcheck.MarkError(err)` para dejar de responder y forzar su reinicio limpio.
* **Consenso de líder propio (Bully sobre TCP):** para evitar que varios monitores reinicien simultáneamente al mismo nodo, los monitores ejecutan **Bully** (`golang/src/monitor/monitor/bully.go`) sobre conexiones TCP cortas con un protocolo binario de 8 bytes (`[uint32 msgType][uint32 fromID]`: `ELECTION`, `OK`, `COORDINATOR` y `HEARTBEAT`). Siempre lidera el monitor vivo con mayor `MONITOR_ID`, gestionado con una máquina de estados de timer único (`stateFollower`, `stateWaitingOK`, `stateWaitingCoordinator`, `stateLeader`) que ignora mensajes de coordinadores con ID menor al líder vigente para evitar oscilaciones al arrancar. Solo el líder activo enciende su `HealthChecker` (`OnBecomeLeader` / `OnStepDown`).
* **Monitoreo mutuo y Docker-in-Docker acotado:** el líder incorpora automáticamente a sus monitores pares (`PEERS`) como objetivos del `HealthChecker`, de forma que si cae un monitor (incluso el líder anterior), el nuevo líder lo reinicia y al volver se reincorpora a la elección. Cuando un servicio acumula `MAX_MISSED_PINGS = 5` fallos consecutivos (1 ping/s, timeout `500 ms`), `DockerRestarter` envía un único HTTP `POST /containers/<nombre>/restart?t=1` por `/var/run/docker.sock`, respetando un *cooldown* de `8 s` por contenedor y una ventana de gracia de `5 s` al asumir liderazgo. En ningún momento se consulta Docker para decidir si un proceso está vivo.

### 4.4. Apagado ordenado (`Graceful Shutdown`)

Todos los procesos en Go capturan `SIGTERM` y `SIGINT` mediante `common/shutdown`. Al recibir la señal cancelan el contexto raíz, detienen el consumo de nuevos mensajes en RabbitMQ (`StopConsuming()`) o nuevas conexiones TCP, dejan finalizar los mensajes en curso (o los liberan para que RabbitMQ los reencole) y cierran ordenadamente canales, sockets, archivos WAL, lápidas y temporales en disco.

---

## 5. Validación, pruebas de caos y comparación de performance

### 5.1. Validación funcional contra el notebook de referencia

Validamos cada corrida de forma automatizada con `scripts/comparar.py` contra el notebook de referencia de la cátedra (`scripts/analisis_cliente.ipynb`, ejecutado con `scripts/notebook.sh`). El comparador verifica coincidencia exacta en Q1, Q3 y Q5 (como conjuntos de filas sin depender del orden), el Top 20 y criterio de desempate en Q4, y que todas las filas de Q2 pertenezcan a la selección esperada sin duplicados.

### 5.2. Simulador de fallas automatizado (Chaos Monkey)

Desarrollamos `scripts/simular_fallas.py` (Python 3 estándar) para inyectar caídas abruptas (`SIGKILL`) mientras los clientes procesan un volumen significativo del dataset. Excluye automáticamente a RabbitMQ y preserva siempre un monitor seguidor vivo (nunca al líder Bully), garantizando que sobreviva al menos un monitor y que las caídas puedan disparar elecciones de líder. Soporta tres escenarios automatizados y filtros por prefijo (`--only` / `--exclude`):

* **`random` (Chaos Monkey periódico):** cada `--interval` segundos mata al azar un contenedor entre workers, load balancers y monitores elegibles, verificando que el líder lo detecte por UDP y lo reinicie sin alterar los resultados finales. Con `--only monitor_` permite focalizar las bajas en los monitores para observar elecciones de líder Bully en vivo.
* **`catastrophe`:** mata simultáneamente todos los contenedores elegibles para poner a prueba la recuperación masiva de WALs, el reencolado en RabbitMQ, la elección de líder y los reinicios concurrentes.
* **`client-gateway`:** mata y vuelve a levantar un `client_*` (validando la limpieza de `.tmp-attempt-*` y el reintento atómico) y mata un `gateway_*` en plena transferencia (validando el `ABORT` desde `open_sessions`, la reconexión del cliente a otro Gateway vía Load Balancer y el reinicio del Gateway caído).

### 5.3. Comparación de performance contra TP de Escalabilidad

Para medir de forma justa el overhead de la arquitectura con tolerancia a fallas frente a la entrega de Escalabilidad (`tag tp-escalabilidad`), construimos `scripts/performance.py`, que automatiza ambas mediciones en igualdad de condiciones (sin fallas, mismo hardware, mismo dataset en `input/client_{0,1,2}` y misma topología de 3 réplicas por etapa de procesamiento):

1. Levanta `tp-escalabilidad` en un *worktree* temporal de Git generando la topología de 3 réplicas por etapa (alineando `q3_vocabulary_join` a 3 réplicas en ambas versiones), espera a que los Gateways y Tokenizers estén listos y cronometra desde el arranque de los clientes hasta que todos salen con código `0`.
2. Repite el mismo procedimiento sobre la versión actual de `tolerancia` (con 3 Load Balancers, 3 monitores, WALs con `fsync`, *publisher confirms*, healthchecks UDP y canal de control), limpiando volúmenes y `output/` entre corridas.
3. Ejecuta 3 repeticiones por versión (guardando el resumen en `output/performance/*.csv`) para amortiguar la variabilidad de red de Wikimedia en Q2.

| Versión | Topología | Promedio (s) | Delta vs. Escalabilidad | Mín / Máx (s) | Corridas (s) |
| :--- | :--- | ---: | ---: | :---: | :--- |
| `tp-escalabilidad` | 3 clientes, 3 réplicas/etapa, 1 LB | *Pendiente* | baseline | *Pendiente* | *Pendiente* |
| `tolerancia` | 3 clientes, 3 réplicas/etapa, 3 LBs, 3 monitores | *Pendiente* | *Pendiente* | *Pendiente* | *Pendiente* |

*(Completar esta tabla y el análisis de los valores obtenidos una vez ejecutado `python3 scripts/performance.py`).*

El overhead esperado en `tolerancia` se explica por las escrituras síncronas a disco (`fsync` en los registros de WAL y lápidas), los *publisher confirms* de RabbitMQ y el envío de mensajes vacíos por `batch_id` — parcialmente compensado por el aumento de `prefetch` (`4` y `20` frente a `1`) y la eliminación de las rondas de sincronización de EOF entre réplicas.

---

## 6. Límites y consideraciones finales

* **Topología fija durante la ejecución:** la cantidad de réplicas de las etapas sharded (`q3_vocabulary_join`, `q4_word_counter`, `q5_avg_partial`, `q2_image_fetcher`) se define al generar el Compose y se mantiene fija durante la corrida para que los hashes y el conteo de particiones esperadas sean consistentes.
* **Dependencias externas y punto único de mensajería:** RabbitMQ actúa como bus central de mensajería (no se replica dentro del alcance del TP) y la velocidad de Q2 está acotada por la latencia y las cuotas de descarga de Wikimedia.
* **Tiempo de recuperación acotado:** ante la caída de un nodo, la detección toma en torno a `MAX_MISSED_PINGS × CHECK_INTERVAL` ($\approx 5\text{ s}$) más el tiempo de reinicio del contenedor y el replay de su WAL, tiempo durante el cual las etapas sin afinidad continúan procesando normalmente en las réplicas restantes.
