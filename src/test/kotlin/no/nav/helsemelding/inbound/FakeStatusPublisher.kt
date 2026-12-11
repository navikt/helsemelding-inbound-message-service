package no.nav.helsemelding.inbound

import no.nav.helsemelding.inbound.model.ProcessingResult
import no.nav.helsemelding.inbound.publisher.StatusPublisher
import org.apache.kafka.clients.producer.RecordMetadata
import kotlin.uuid.Uuid

class FakeStatusPublisher : StatusPublisher {
    var publishCount = 0
        private set
    var publishedKey: Uuid? = null
        private set
    var publishedResult: ProcessingResult? = null
        private set

    private var publishingResult: Result<RecordMetadata>? = null

    fun givenPublishingResult(result: Result<RecordMetadata>) {
        publishingResult = result
    }

    override suspend fun publish(
        key: Uuid,
        result: ProcessingResult
    ): Result<RecordMetadata> {
        publishCount++
        publishedKey = key
        publishedResult = result

        return checkNotNull(publishingResult) { "Publishing result is not set" }
    }
}
