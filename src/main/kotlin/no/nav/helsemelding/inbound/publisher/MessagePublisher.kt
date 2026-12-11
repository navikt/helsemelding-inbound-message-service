package no.nav.helsemelding.inbound.publisher

import io.github.nomisRev.kafka.publisher.KafkaPublisher
import io.github.oshai.kotlinlogging.KotlinLogging
import no.nav.helsemelding.inbound.config
import no.nav.helsemelding.inbound.model.ProcessingResult
import no.nav.helsemelding.inbound.model.StatusMessage
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import kotlin.uuid.Uuid

const val ATTACHMENT_COUNT_HEADER = "attachments-count"

private val log = KotlinLogging.logger {}

fun interface MessagePublisher {
    suspend fun publish(
        key: String,
        payload: ByteArray,
        attachmentCount: Int
    ): Result<RecordMetadata>
}

class DialogMessagePublisher(
    private val kafkaPublisher: KafkaPublisher<String, ByteArray>
) : MessagePublisher {

    override suspend fun publish(
        key: String,
        payload: ByteArray,
        attachmentCount: Int
    ): Result<RecordMetadata> {
        val dialogMessageTopic = config().kafka.topics.dialogMessage

        val producerRecord = ProducerRecord(
            dialogMessageTopic,
            key,
            payload
        )

        producerRecord.headers().add(
            ATTACHMENT_COUNT_HEADER,
            attachmentCount.toString().toByteArray(Charsets.UTF_8)
        )

        return kafkaPublisher.publishScope {
            publishCatching(producerRecord)
        }
            .onSuccess {
                log.info { "Published incoming message with $key to: $dialogMessageTopic" }
            }
            .onFailure { t ->
                log.error(t) { "Failed publishing incoming message with key: $key" }
            }
    }
}

fun interface StatusPublisher {
    suspend fun publish(
        key: Uuid,
        result: ProcessingResult
    ): Result<RecordMetadata>
}

class StatusMessagePublisher(
    private val publishRecord: suspend (ProducerRecord<String, ByteArray>) -> Result<RecordMetadata>
) : StatusPublisher {

    constructor(kafkaPublisher: KafkaPublisher<String, ByteArray>) : this({ record ->
        kafkaPublisher.publishScope { publishCatching(record) }
    })

    override suspend fun publish(
        key: Uuid,
        result: ProcessingResult
    ): Result<RecordMetadata> {
        val statusMessageTopic = config().kafka.topics.statusMessage
        val statusMessage = StatusMessage.from(result)

        val producerRecord = ProducerRecord(
            statusMessageTopic,
            key.toString(),
            statusMessage.toJson().encodeToByteArray()
        )

        return publishRecord(producerRecord)
            .onSuccess {
                log.info { "Published EDI 1.0 status message with key $key to: $statusMessageTopic" }
            }
            .onFailure { t ->
                log.error(t) { "Failed publishing EDI 1.0 status message with key: $key" }
            }
    }
}
