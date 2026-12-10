package no.nav.helsemelding.inbound

import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata

class FakeRecordPublisher {
    var publishCount = 0
        private set
    var publishedRecord: ProducerRecord<String, ByteArray>? = null
        private set

    private var publishingResult: Result<RecordMetadata>? = null

    fun givenPublishingResult(result: Result<RecordMetadata>) {
        publishingResult = result
    }

    fun publish(record: ProducerRecord<String, ByteArray>): Result<RecordMetadata> {
        publishCount++
        publishedRecord = record

        return checkNotNull(publishingResult) { "Publishing result is not set" }
    }
}
