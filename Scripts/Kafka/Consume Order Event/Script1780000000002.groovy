import com.kms.katalon.core.util.KeywordUtil
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS
import groovy.json.JsonSlurper
import internal.GlobalVariable
import java.time.Duration
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import qa.RestFixture

String topic = GlobalVariable.kafkaTopic
String eventId = UUID.randomUUID().toString()
Map event = [eventId: eventId, eventType: 'ORDER_CREATED', orderId: 'ORD-2001', amount: 275000, currency: 'IDR']

Properties config = new Properties()
config.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, GlobalVariable.kafkaBootstrapServers)
config.setProperty(ConsumerConfig.CLIENT_ID_CONFIG, "katalon-qa-${eventId}")
config.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.name)
config.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.name)
config.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, 'false')
config.setProperty(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, 'false')
config.setProperty(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, '10000')

KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)
try {
    List<TopicPartition> partitions = consumer.partitionsFor(topic, Duration.ofSeconds(10)).collect { partition ->
        new TopicPartition(topic, partition.partition())
    }
    assert !partitions.isEmpty() : "No partitions found for ${topic}"
    consumer.assign(partitions)

    // Capture the offset before an independent producer publishes the fixture.
    Map<TopicPartition, Long> startOffsets = consumer.endOffsets(partitions, Duration.ofSeconds(10))
    startOffsets.each { partition, offset -> consumer.seek(partition, offset) }
    def triggerResponse = RestFixture.send(GlobalVariable.apiBaseUrl, 'POST', '/fixtures/kafka', event)
    WS.verifyResponseStatusCode(triggerResponse, 202)
    assert RestFixture.json(triggerResponse).eventId == eventId

    ConsumerRecord<String, String> message = null
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos()
    while (message == null && System.nanoTime() < deadline) {
        message = consumer.poll(Duration.ofMillis(500)).find { record -> record.key() == eventId }
    }

    assert message != null : "No record with key ${eventId} arrived on ${topic} within 15 seconds"
    assert message.topic() == topic
    assert message.offset() >= startOffsets[new TopicPartition(topic, message.partition())]
    assert new JsonSlurper().parseText(message.value()) == event
    KeywordUtil.logInfo("Read ${topic} partition ${message.partition()} offset ${message.offset()}, key ${eventId}")
} finally {
    consumer.close(Duration.ofSeconds(5))
}
