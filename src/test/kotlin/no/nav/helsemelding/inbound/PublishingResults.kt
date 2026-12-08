package no.nav.helsemelding.inbound

import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition

fun buildSuccessfulPublishingResult(): Result<RecordMetadata> {
    val record = RecordMetadata(
        TopicPartition("test", 0),
        0L,
        0,
        System.currentTimeMillis(),
        0,
        0
    )
    return Result.success(record)
}
