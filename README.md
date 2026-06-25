# Kafka Order Producer

Un producer Apache Kafka scritto in Python per generare e pubblicare ordini simulati sul topic `orders`. Progetto didattico e punto di partenza per integrazioni reali con sistemi e-commerce o marketplace.

***

## Cos'è un Producer Kafka

Un **Kafka producer** è un client applicativo che pubblica (produce) messaggi su uno o più topic di un cluster Kafka. Il producer non scrive direttamente sulle partizioni: calcola la partizione di destinazione (tramite la chiave del messaggio o un partitioner), serializza il payload, lo accumula in un batch interno e lo invia al broker leader di quella partizione.

Il broker persiste il messaggio in modo durabile e lo rende disponibile ai consumer registrati sul topic. Il producer riceve un acknowledgment (`ack`) dal broker secondo il livello di durabilità configurato (`acks`).

```
[Producer] ──── serializza ──── [Buffer / Batch] ──── rete ──── [Broker / Partizione]
                                                                        │
                                                               [Consumer Group]
```

***

## Cosa fa questo producer

Il producer contenuto in `kafka_order_producer.py`:

- Genera **ordini fittizi** con dati simulati: cliente, prodotti, quantità, totale, stato, metodo di pagamento e timestamp UTC
- Pubblica ogni ordine serializzato come **JSON** sul topic `orders`
- Usa l'`order_id` (UUID v4) come **chiave del messaggio**
- Invia i messaggi in modo **asincrono** con callback di delivery per monitorare l'esito di ogni invio
- Al termine del loop chiama `flush()` per attendere che tutti i messaggi in buffer vengano consegnati prima di uscire

### Struttura di un messaggio

```json
{
  "order_id": "3f8a1c2d-48b1-4c3a-9e7f-0a1b2c3d4e5f",
  "customer": {
    "id": "C004",
    "name": "Sara Conti",
    "email": "sara.conti@example.it",
    "city": "Lanciano"
  },
  "items": [
    {
      "product_id": "P001",
      "product_name": "Laptop Pro 15",
      "category": "Electronics",
      "unit_price": 1299.99,
      "quantity": 2,
      "subtotal": 2599.98
    }
  ],
  "total_amount": 2599.98,
  "currency": "EUR",
  "status": "confirmed",
  "payment_method": "credit_card",
  "created_at": "2026-06-25T13:10:00+00:00"
}
```

***

## La chiave del messaggio: importanza e impatto sull'ordinamento

### Come Kafka assegna le partizioni

Quando un messaggio ha una chiave non nulla, il producer calcola la partizione di destinazione tramite la formula:

```
partizione = murmur2(key) % numero_partizioni
```

Questo garantisce che **tutti i messaggi con la stessa chiave finiscano sempre nella stessa partizione** (purché il numero di partizioni non cambi). Kafka garantisce l'ordinamento *stretto* solo all'interno di una singola partizione: i messaggi in essa sono scritti e letti in ordine FIFO.

### Perché usare `order_id` come chiave

In questo producer ogni ordine usa il proprio UUID come chiave. Questo ha senso se i messaggi relativi allo stesso ordine (es. `created → paid → shipped → delivered`) vengono pubblicati su topic diversi oppure se l'ordinamento globale non è un requisito.

In uno scenario più evoluto, dove lo stesso topic raccoglie **eventi di stato** dello stesso ordine, la chiave corretta è sempre l'`order_id`:

```
Partizione 3: [order_id=ABC → created] → [order_id=ABC → paid] → [order_id=ABC → shipped]
Partizione 7: [order_id=XYZ → created] → [order_id=XYZ → paid]
```

Il consumer che legge la partizione 3 riceverà tutti gli eventi di `ABC` nell'esatto ordine in cui sono stati scritti.

### Ordinamento globale vs. ordinamento per chiave

| Scenario | Soluzione | Trade-off |
|---|---|---|
| Ordine globale assoluto tra tutti i messaggi | Topic con **1 sola partizione** | Nessun parallelismo: 1 consumer, throughput limitato |
| Ordine per entità logica (es. per ordine) | Chiave = identificativo entità | Parallelismo per partizione; ordine garantito per chiave |
| Nessun requisito di ordine | Nessuna chiave (null) | Massimo bilanciamento del carico tra partizioni |

### Attenzione al repartitioning

Se il topic viene ricreato o il numero di partizioni viene modificato, lo stesso `murmur2(key)` produrrà un numero di partizione diverso. I messaggi già scritti non vengono spostati: si rompe la continuità dell'ordinamento per quella chiave. Pianifica con attenzione il numero di partizioni prima di andare in produzione.

### Ordinamento e `max.in.flight.requests.per.connection`

Con retry abilitati e `max.in.flight.requests.per.connection > 1` (default 5), esiste il rischio teorico che un batch rifiutato venga ritrasmesso *dopo* che il batch successivo è già stato accettato, invertendo l'ordine. Per eliminare questo rischio usa il **producer idempotente**:

```python
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True,  # impone acks=all, retries=MAX, max.in.flight=5
})
```

A partire da Kafka 3.0, `enable.idempotence=True` è il default.

***

## Serializzazione con Avro e Schema Registry

Il producer attuale usa JSON puro, che è leggibile ma non garantisce la conformità strutturale dei messaggi nel tempo. **Apache Avro** con **Confluent Schema Registry** risolve questo problema: definisce uno schema formale, lo registra centralmente e lo versiona.

### Come funziona il wire format Avro

Ogni messaggio serializzato con Avro + Schema Registry ha questo formato binario:

```
[0x00][schema_id (4 byte big-endian)][payload Avro binario]
```

Il byte `0x00` è il magic byte che identifica il protocollo Confluent. Il consumer legge i primi 5 byte, contatta lo Schema Registry per ottenere lo schema corrispondente all'ID e deserializza il payload.

### Installazione

```bash
pip install confluent-kafka[avro] fastavro requests
```

### Definizione dello schema Avro

Crea il file `schemas/order.avsc`:

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.example.orders",
  "fields": [
    {"name": "order_id",       "type": "string"},
    {"name": "customer_id",    "type": "string"},
    {"name": "customer_name",  "type": "string"},
    {"name": "total_amount",   "type": "double"},
    {"name": "currency",       "type": "string",  "default": "EUR"},
    {"name": "status",         "type": "string"},
    {"name": "payment_method", "type": "string"},
    {"name": "created_at",     "type": "string"}
  ]
}
```

### Producer con AvroSerializer

```python
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    SerializationContext, MessageField, StringSerializer
)
import json

# 1. Carica lo schema dal file
with open("schemas/order.avsc") as f:
    schema_str = f.read()

# 2. Configura il client dello Schema Registry
sr_client = SchemaRegistryClient({"url": "http://localhost:8081"})

# 3. Crea il serializzatore Avro
avro_serializer = AvroSerializer(
    schema_registry_client=sr_client,
    schema_str=schema_str,
    to_dict=lambda obj, ctx: obj,  # il messaggio è già un dict
)

string_serializer = StringSerializer("utf_8")

# 4. Crea il producer
producer = Producer({"bootstrap.servers": "localhost:9092"})

# 5. Produci un messaggio
order = {
    "order_id": "abc-123",
    "customer_id": "C001",
    "customer_name": "Mario Rossi",
    "total_amount": 149.99,
    "currency": "EUR",
    "status": "confirmed",
    "payment_method": "credit_card",
    "created_at": "2026-06-25T13:00:00+00:00",
}

producer.produce(
    topic="orders",
    key=string_serializer(order["order_id"]),
    value=avro_serializer(
        order,
        SerializationContext("orders", MessageField.VALUE)
    ),
)
producer.flush()
```

Al primo invio, il serializzatore registra automaticamente lo schema nello Schema Registry sotto il subject `orders-value` (convenzione TopicNameStrategy).

### Avviare lo Schema Registry in locale

Con la CLI Confluent è sufficiente aggiungere Schema Registry al `docker-compose` oppure usarlo dal profilo `confluent local`:

```bash
# Con Docker Compose (aggiunta al profilo Confluent)
docker run -d \
  --name schema-registry \
  -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=localhost:9092 \
  -e SCHEMA_REGISTRY_HOST_NAME=schema-registry \
  -e SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081 \
  -p 8081:8081 \
  confluentinc/cp-schema-registry:latest
```

Verifica che sia attivo:
```bash
curl http://localhost:8081/subjects
```

***

## Schema Evolution

Lo schema di un messaggio Kafka non è immutabile: nel tempo potrebbe essere necessario aggiungere campi, rimuoverne, o cambiarne il tipo. **Schema Evolution** è il processo controllato di modifica dello schema senza interrompere producer e consumer esistenti.

Lo Schema Registry applica regole di compatibilità prima di accettare una nuova versione dello schema.

### Modalità di compatibilità

| Modalità | Chi può essere aggiornato per primo | Regola pratica |
|---|---|---|
| `BACKWARD` (default) | Consumer | I consumer con lo schema nuovo leggono messaggi scritti con lo schema vecchio |
| `FORWARD` | Producer | I consumer con lo schema vecchio leggono messaggi scritti con lo schema nuovo |
| `FULL` | Entrambi in qualsiasi ordine | Schema nuovo e vecchio si leggono a vicenda |
| `BACKWARD_TRANSITIVE` | Consumer | Compatibilità backward con *tutte* le versioni precedenti |
| `FORWARD_TRANSITIVE` | Producer | Compatibilità forward con *tutte* le versioni precedenti |
| `FULL_TRANSITIVE` | Entrambi | Compatibilità bidirezionale con *tutte* le versioni precedenti |
| `NONE` | — | Nessun controllo (sconsigliato in produzione) |

### Esempio pratico: aggiunta di un campo (BACKWARD)

**Schema v1** (attuale):
```json
{
  "type": "record",
  "name": "Order",
  "fields": [
    {"name": "order_id",    "type": "string"},
    {"name": "total_amount","type": "double"},
    {"name": "status",      "type": "string"}
  ]
}
```

**Schema v2**: si aggiunge il campo `discount_percentage` con default `0.0`.

```json
{
  "type": "record",
  "name": "Order",
  "fields": [
    {"name": "order_id",             "type": "string"},
    {"name": "total_amount",         "type": "double"},
    {"name": "status",               "type": "string"},
    {"name": "discount_percentage",  "type": "double", "default": 0.0}
  ]
}
```

✅ **Compatibile BACKWARD**: un consumer aggiornato alla v2 che legge un messaggio v1 (senza `discount_percentage`) userà il valore di default `0.0`.

### Esempio pratico: rimozione di un campo (FORWARD)

**Schema v2 → v3**: si rimuove il campo `status` perché spostato su un altro topic.

```json
{
  "type": "record",
  "name": "Order",
  "fields": [
    {"name": "order_id",    "type": "string"},
    {"name": "total_amount","type": "double"}
  ]
}
```

✅ **Compatibile FORWARD**: un consumer vecchio (v2) che legge un messaggio v3 semplicemente ignora il campo `status` mancante.
❌ **Non compatibile BACKWARD**: un consumer v3 che legge un messaggio v2 non trova `status`, ma nella v3 quel campo non ha un default → errore di deserializzazione.

### Esempio pratico: cambio di tipo (incompatibile)

Cambiare `total_amount` da `double` a `string` **non è compatibile in nessuna modalità**: i consumer esistenti fallirebbero la deserializzazione. In questi casi la strategia corretta è:

1. Aggiungere un nuovo campo `total_amount_str` (string) mantenendo il vecchio
2. Migrare i producer per popolare entrambi i campi
3. Migrare i consumer per usare il nuovo campo
4. Deprecare e poi rimuovere il campo vecchio

### Configurare la compatibilità tramite REST API

```bash
# Leggere la compatibilità corrente per un subject
curl http://localhost:8081/config/orders-value

# Impostare FULL_TRANSITIVE per il subject orders-value
curl -X PUT \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "FULL_TRANSITIVE"}' \
  http://localhost:8081/config/orders-value

# Testare se una nuova versione è compatibile prima di registrarla
curl -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[...]}"}' \
  http://localhost:8081/compatibility/subjects/orders-value/versions/latest
```

***

## Configurazioni principali del Producer

### Tabella di riferimento

| Parametro | Default | Descrizione |
|---|---|---|
| `bootstrap.servers` | — | Lista di broker iniziali per la connessione al cluster. Non deve contenere tutti i broker: Kafka scopre il resto automaticamente. |
| `acks` | `all` (da Kafka 3.0) | Livello di acknowledgment prima di considerare il messaggio inviato. `0` = nessun ack, `1` = solo leader, `all`/`-1` = tutti i replica ISR. |
| `linger.ms` | `5` (da Kafka 3.0) | Millisecondi di attesa prima di spedire un batch, anche se non è pieno. Aumentarlo migliora il throughput al costo di latenza. |
| `batch.size` | `16384` (16 KB) | Dimensione massima di un singolo batch in byte. Batch più grandi riducono i round-trip di rete ma aumentano la memoria usata per partizione. |
| `buffer.memory` | `33554432` (32 MB) | Memoria totale del buffer interno del producer. Se si riempie, `produce()` blocca fino a `max.block.ms`. |
| `max.block.ms` | `60000` (60 s) | Tempo massimo di attesa se il buffer è pieno o i metadati non sono disponibili prima di lanciare un'eccezione. |
| `compression.type` | `none` | Algoritmo di compressione per i batch: `none`, `gzip`, `snappy`, `lz4`, `zstd`. `lz4` è il miglior compromesso velocità/ratio. |
| `retries` | `INT_MAX` | Numero di tentativi automatici in caso di errore transitorio. Limitato nel tempo da `delivery.timeout.ms`. |
| `delivery.timeout.ms` | `120000` (2 min) | Timeout totale per la consegna di un messaggio, inclusi retry e attesa di ack. |
| `retry.backoff.ms` | `100` | Attesa tra un retry e il successivo. |
| `enable.idempotence` | `true` (da Kafka 3.0) | Garantisce che ogni messaggio venga scritto **esattamente una volta** nella partizione, anche in caso di retry. Richiede `acks=all`. |
| `max.in.flight.requests.per.connection` | `5` | Numero massimo di batch in volo contemporaneamente verso un singolo broker. Con idempotenza abilitata, Kafka gestisce il reordering. |
| `request.timeout.ms` | `30000` (30 s) | Timeout per una singola richiesta al broker. |
| `client.id` | `""` | Identificativo del producer nei log del broker. Utile per il debugging. |

### Profili di configurazione consigliati

**Alta latenza tollerata, massimo throughput:**
```python
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "linger.ms": 20,
    "batch.size": 65536,          # 64 KB
    "buffer.memory": 134217728,   # 128 MB
    "compression.type": "lz4",
    "acks": "1",
})
```

**Bassa latenza, throughput secondario:**
```python
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "linger.ms": 0,
    "batch.size": 16384,          # 16 KB (default)
    "compression.type": "none",
    "acks": "1",
})
```

**Massima durabilità (finanziario, mission-critical):**
```python
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "all",
    "enable.idempotence": True,
    "retries": 2147483647,
    "delivery.timeout.ms": 300000,  # 5 minuti
    "linger.ms": 5,
    "compression.type": "snappy",
})
```

### Come calcolare la memoria necessaria

Ogni partizione attiva alloca un buffer pari a `batch.size`. La formula per stimare il consumo massimo è:

```
memoria_necessaria = batch.size × numero_partizioni_attive
```

Se `buffer.memory < batch.size × partizioni`, le partizioni in eccesso non verranno bufferizzate e il producer inizierà a bloccarsi. Con i default (32 MB buffer, 16 KB batch) si possono gestire fino a 2.048 partizioni attive simultaneamente prima di saturare il buffer.

### Processi sincroni e asincroni
Nel producer che hai, l'invio è **asincrono** — ma c'è il `flush()` finale che lo rende bloccante a fine ciclo.

**Come funziona esattamente:**
Ogni chiamata a `producer.produce(...)` **non aspetta** la conferma del broker: mette il messaggio in un **buffer interno** di `librdkafka` e ritorna immediatamente. È il comportamento asincrono di default di `confluent-kafka`.

```# Asincrono: mette in buffer e torna subito
producer.produce(topic=TOPIC, key=..., value=..., callback=delivery_report)

# Poll processa gli eventi di delivery già completati (trigghera i callback)
producer.poll(0)
```

`producer.poll(0)` non blocca — chiede semplicemente a `librdkafka` di processare gli **acknowledgment** già arrivati dal broker, eseguendo i callback relativi.

Il `flush()` alla fine del loop è **l'unico punto bloccante**: aspetta che tutti i messaggi nel buffer siano stati consegnati (o vadano in errore) prima di uscire.

```producer.flush()  # blocca finché il buffer è vuoto
```

**Le tre modalità a confronto**
| Modalità | Come si fa | Comportamento |
|---|---|---|
| **Asincrona pura** | `produce()` + `poll(0)` | Non blocca mai, massimo throughput |
| **Fire-and-forget** | Solo `produce()`, nessun `poll` né `flush` | Pericoloso: i messaggi in buffer vengono scartati all'uscita del processo |
| **Sincrona** | `produce()` +  `flush()` ad ogni messaggio | Blocca fino all'ack del broker per ogni singolo messaggio, throughput basso |

**Come renderlo sincrono messaggio per messaggio**
Se vuoi la certezza che ogni messaggio sia stato consegnato **prima** di produrre il successivo, sposta il `flush()` dentro il loop:

```for i in range(N_MESSAGES):
    order = build_order()
    producer.produce(
        topic=TOPIC,
        key=order["order_id"],
        value=json.dumps(order),
        callback=delivery_report,
    )
    producer.flush()  # blocca qui fino all'ack
    time.sleep(DELAY_SECONDS)
```

In produzione però questo approccio è sconsigliato: azzera il batching e riduce drasticamente il throughput. La modalità asincrona con `flush()` finale è il giusto compromesso per la maggior parte dei casi.

***

## Prerequisiti e avvio

### Requisiti

- Python 3.8+
- Docker Desktop avviato
- Confluent CLI installata (versione ≥ 3.18.0)

### Installazione dipendenze

```bash
pip install confluent-kafka
# Con supporto Avro (opzionale):
pip install "confluent-kafka[avro]" fastavro
```

### Avvio del broker locale

```bash
# Avvia Kafka in locale tramite Docker
confluent local kafka start

# Crea il topic (se non esiste già)
confluent local kafka topic create orders --partitions 3
```

### Esecuzione

```bash
python kafka_order_producer.py
```

I parametri `N_MESSAGES` e `DELAY_SECONDS` sono configurabili direttamente in cima alla funzione `main()`.

***

## Struttura del repository

```
kafka-order-producer/
├── kafka_order_producer.py   # Producer principale (JSON)
├── schemas/
│   └── order.avsc            # Schema Avro (per evoluzione futura)
├── requirements.txt
└── README.md
```

`requirements.txt`:
```
confluent-kafka>=2.3.0
```

***

## Riferimenti

- [Confluent Python Client — documentazione ufficiale](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [Schema Registry — Confluent Developer](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Kafka Producer Configuration — Apache Kafka](https://kafka.apache.org/documentation/#producerconfigs)
- [Schema Evolution best practices — Conduktor](https://www.conduktor.io/glossary/schema-evolution-best-practices)
- [Kafka Ordering Guarantees](https://developer.confluent.io/courses/architecture/guarantees/)