# Payment Ledger

A Java 21 and Spring Boot 3 demo of Kafka-driven transfers through an in-memory H2 ledger. The default runner starts a local embedded KRaft broker on a random port. Kafka and H2 data start fresh on every run in this mode.

## Run

Install Java 21+ and Maven, then run:

```sh
mvn spring-boot:run
```

Open <http://localhost:8080>. For a packaged run, use `mvn package` and `java -jar target/payment-listener-kafka-1.0.0.jar`.

For a local external broker, set `KAFKA_EMBEDDED=false` and `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` before starting. The default input and dead-letter topics are `payment.transactions` and `payment.transactions.DLT`. You can override them with `KAFKA_TOPIC` and `KAFKA_DLQ`, and set the consumer group with `KAFKA_GROUP_ID`. Use dedicated demo topics and a dedicated group on an external broker. Kafka messages and offsets can outlive the in-memory database in this mode. The app listens on loopback by default and is intended for local demos.

## Run with Docker Compose

With Docker running, start the application and a separate single-node [Apache Kafka broker](https://kafka.apache.org/39/getting-started/docker/):

```sh
docker compose up --build --wait
```

Open <http://localhost:8080>. If port 8080 is already in use, set `APP_HOST_PORT` to a free port before starting Compose and open that port instead. The application connects to Kafka over the Compose network. Local Kafka clients can use `localhost:9092`. To stop the stack, run `docker compose down`.

## Run the tests

```sh
mvn test
```

The integration tests start embedded Kafka and H2, so they run without Docker. They verify the `CTT-001` through `CTT-012` catalog, publishing a selected transfer through the REST API, balance changes, rollback with surviving audit and dead-letter delivery, and circuit trip, blocking, and recovery.

## Enable the transaction assistant

The dashboard shows recorded failure evidence by default. Set `AI_ENABLED=true` before starting the app to enable Spring AI enrichment and summaries.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `AI_ENABLED` | `false` | Enable model calls |
| `OPENAI_API_KEY` | `local` | Set an OpenAI API key for hosted OpenAI, or the value required by your local provider |
| `OPENAI_BASE_URL` | `https://api.openai.com` | Provider origin |
| `OPENAI_COMPLETIONS_PATH` | `/v1/chat/completions` | Chat completion path relative to the origin |
| `OPENAI_MODEL` | `gpt-4o-mini` | Tool-capable chat model served by that provider |
| `AI_CONNECT_TIMEOUT` / `AI_READ_TIMEOUT` | `2s` / `8s` | Connection and read timeouts for provider requests |

For an OpenAI-compatible server on your machine, point `OPENAI_BASE_URL` at its origin, for example `http://localhost:11434`, and set `OPENAI_MODEL` to an installed model with tool support. When the app runs in Docker Desktop and the provider runs on the host, use `host.docker.internal` in place of `localhost`. Compose passes these environment variables to the app. See the [Spring AI ChatClient reference](https://docs.spring.io/spring-ai/reference/1.1/api/chatclient.html).

Publish CTT-004, then ask **Why did CTT-004 fail?** in the dashboard's Transaction triage panel. You can also send `{"question":"Why did this transfer fail?","reference":"CTT-004"}` to `POST /api/ai/triage`. The response includes the answer source, the AI circuit state, current metrics, and matching failure evidence. Use `GET /api/ai/insights?reference=CTT-004` to inspect recent recorded outcomes and their structured enrichment.

The listener records the outcome after the transfer returns or rolls back. A bounded background worker handles enrichment, while the triage tools use short read-only lookups. Provider timeouts or an open AI circuit leave the recorded evidence available. The latest 100 outcomes are held in memory and reset on restart. Model requests may include operator questions, transaction IDs, amounts, currency, transaction type, recorded failure reasons, and service counters. The application omits raw Kafka payloads, account IDs, and descriptions from the model context.

## Try the flows

1. **Commit.** Publish CTT-001 or send a valid custom transfer. Check both balances and the new ledger row. Publishing the entire CSV from a fresh start produces 12 events, 10 commits and 2 failures, with the circuit remaining closed.
2. **Roll back.** Send a custom transfer with sufficient funds and enable **Simulate failure after writing to H2**. The service flushes the debits, credits and ledger entry, then throws a checked exception. Both balances and the committed count stay at their previous values. The independent audit record survives, and the payload goes to the dead-letter topic. An overdraft or currency mismatch also goes to the dead-letter topic.
3. **Trip.** Reset the breaker and submit four failing custom transfers. The count-based window opens at three failures out of four calls or more. You can also use **Trip circuit**. Publish another event while open and watch the blocked counter. This event goes directly to the dead-letter topic without invoking the transfer service.
4. **Recover.** Choose **Allow one probe** while open or wait 30 seconds for HALF_OPEN. Send one valid transfer to close the circuit, or send a failing one to reopen it. **Reset circuit** immediately closes it and clears its rolling history. Publish a fresh event to retry a transfer.

## API and metrics

| Endpoint | Purpose |
| --- | --- |
| `GET /api/dashboard` | Delivery counters, listener and circuit state, balances, ledger and audit history |
| `GET /api/samples` | CSV catalog imported into H2 |
| `POST /api/samples/publish` | Publish all with an empty request body, or provide `{"ids":["CTT-001","CTT-004"]}` |
| `POST /api/transactions` | Publish a custom transaction |
| `POST /api/circuit/{open,probe,reset}` | Control the circuit |
| `GET /actuator/health`, `GET /actuator/metrics` | App health and Micrometer metric names |

A custom transaction body looks like this:

```json
{"accountFrom":"OPERATING","accountTo":"VENDORS","amount":25.00,"currency":"USD","txType":"TRANSFER","shouldFail":false,"description":"Manual supplier payment"}
```

The dashboard polls every 1.5 seconds. Produced counts broker-acknowledged sends to the input topic. Consumed counts listener deliveries, including redeliveries and circuit-blocked events. Failed counts listener failures excluding circuit rejections. Committed comes from the H2 ledger row count. Metrics are per process, and the DLQ publish must succeed before the failed input can be recovered. A repeated CSV publication receives new transaction IDs, while redelivery of a committed ID cannot post another transfer.

