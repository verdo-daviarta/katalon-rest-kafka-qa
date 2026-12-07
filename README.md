# Katalon REST and Kafka QA

A Katalon Studio project for testing a synthetic `ORDER_CREATED` event over REST and Apache Kafka. REST events are stored in memory and Kafka runs as a single KRaft broker.

| Test case | Katalon role | Checks |
| --- | --- | --- |
| `Publish and Read Order Event` | REST producer and consumer | `POST /events` creates an event (`201`). `GET /events/{id}` reads the identical payload (`200`). A duplicate returns `409` and an unknown ID returns `404`. The test deletes its own event afterward. |
| `Consume Order Event` | Kafka consumer | Records the topic's current offsets, asks a separate fixture producer to publish an event, and reads from Kafka using `KafkaConsumer`. Verifies the unique key, topic, offset, and complete JSON payload. |

## Run from Katalon Studio

1. Install Katalon Studio 11.7, Node.js 18 or newer, and Java 17 or newer. Download and extract [Apache Kafka 4.1.1](https://archive.apache.org/dist/kafka/4.1.1/kafka_2.13-4.1.1.tgz). The extracted Kafka directory contains `libs` and `config`.
2. From the project root, run the fixture launcher with the extracted Kafka directory. Use the corresponding local path on your machine.

   ```powershell
   node fixtures/start.mjs 'C:\Tools\kafka_2.13-4.1.1'
   ```

   Wait for `Kafka ready` and `REST fixture ready`. The launcher copies the Kafka client JAR to `Drivers` before starting. Keep the terminal open. The broker uses `127.0.0.1:19092`, the topic is `qa.orders.v1`, and the API runs at `http://127.0.0.1:18080`.

3. In Katalon Studio, choose **File → Open Project** and select the folder containing `KatalonRestKafkaQA.prj`. If the project was already open before starting the fixtures, reopen it to load the Kafka driver. Open **Test Suites → REST and Kafka Integration**, select the `default` profile, and click **Run**. Alternatively, open either test case and run it individually.
4. Check the execution result in the Katalon Log Viewer. Broker logs are written under `.runtime`.
5. Press **Ctrl+C** in the fixture terminal to stop the local API and broker.

To start only the REST API, run `node fixtures/start.mjs --rest-only`, then select the REST test case in Katalon Studio. Kafka testing requires starting the full fixture.

## Kafka event flow

Katalon calls `POST /fixtures/kafka` to request test data. The fixture uses Apache Kafka's console producer to publish the event with its generated UUID as the record key. Katalon reads directly from the broker with the Apache Kafka Java consumer. Each run uses a fresh UUID and starts at offsets captured before publication, which lets the test ignore old records and unrelated events.

The project runs directly in Katalon Studio. Katalon Studio MCP is optional.
