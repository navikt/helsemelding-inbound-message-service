package no.nav.helsemelding.inbound.publisher

import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.json.Json
import no.nav.helsemelding.inbound.FakeRecordPublisher
import no.nav.helsemelding.inbound.buildSuccessfulPublishingResult
import no.nav.helsemelding.inbound.model.ProcessingResult
import kotlin.uuid.Uuid

private const val STATUS_MESSAGE_TOPIC = "helsemelding.in.xml.status.edi1"

class StatusMessagePublisherSpec : StringSpec(
    {
        val messageId = Uuid.random()
        val trackingId = Uuid.random()

        val expectedPayloads = listOf(
            ProcessingResult.SUCCESS to """{"status":"OK"}""",
            ProcessingResult.DUPLICATE_MESSAGE_DETECTED to """{"status":"REJECTED","reason":"DUPLICATE_MESSAGE_DETECTED"}"""
        )
        for ((result, expectedPayload) in expectedPayloads) {
            "publishes the status for $result" {
                val publisher = FakeRecordPublisher().apply { givenPublishingResult(buildSuccessfulPublishingResult()) }
                StatusMessagePublisher(publisher::publish).publish(messageId, result, trackingId).getOrThrow()

                publisher.publishCount shouldBe 1
                val record = checkNotNull(publisher.publishedRecord)
                record.topic() shouldBe STATUS_MESSAGE_TOPIC
                record.key() shouldBe messageId.toString()
                Json.parseToJsonElement(record.value().decodeToString()) shouldBe Json.parseToJsonElement(expectedPayload)
            }
        }

        "returns a Kafka publication failure" {
            val failure = IllegalStateException("Kafka unavailable")
            val publisher = FakeRecordPublisher().apply { givenPublishingResult(Result.failure(failure)) }
            val result = StatusMessagePublisher(publisher::publish)
                .publish(messageId, ProcessingResult.SUCCESS, trackingId)

            result.exceptionOrNull() shouldBe failure
        }
    }
)
