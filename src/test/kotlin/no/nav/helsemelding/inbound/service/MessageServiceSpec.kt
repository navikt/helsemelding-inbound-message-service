package no.nav.helsemelding.inbound.service

import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.withTimeout
import no.nav.helsemelding.inbound.FakeAttachmentClient
import no.nav.helsemelding.inbound.FakeMessagePublisher
import no.nav.helsemelding.inbound.FakeMessageRepository
import no.nav.helsemelding.inbound.FakeStatusPublisher
import no.nav.helsemelding.inbound.FakeValidationService
import no.nav.helsemelding.inbound.buildSuccessfulPublishingResult
import no.nav.helsemelding.inbound.metrics.CustomMetrics
import no.nav.helsemelding.inbound.metrics.ErrorTypeTag
import no.nav.helsemelding.inbound.metrics.FakeMetrics
import no.nav.helsemelding.inbound.metrics.Metrics
import no.nav.helsemelding.inbound.model.ProcessingResult
import no.nav.helsemelding.inbound.model.ValidationResult
import no.nav.helsemelding.inbound.publisher.StatusPublisher
import no.nav.helsemelding.messageconverter.MsgHeadMessageConverter
import kotlin.time.Duration.Companion.seconds
import kotlin.uuid.Uuid

class MessageServiceSpec : StringSpec(
    {
        val xml = readFileToString("message_without_attachments.xml")
        val messageId = Uuid.parse("516a02d8-dce6-4f02-8be2-a7bbe6144a58")
        val outcomes = listOf(
            ValidationResult.OK to ProcessingResult.SUCCESS,
            ValidationResult.DUPLICATE_MESSAGE_DETECTED to ProcessingResult.DUPLICATE_MESSAGE_DETECTED
        )

        for ((validationResult, expectedResult) in outcomes) {
            "records $expectedResult and publishes it with the XML message ID" {
                val publisher = FakeStatusPublisher().apply { givenPublishingResult(buildSuccessfulPublishingResult()) }
                val repository = FakeMessageRepository()

                handleMessage(xml, publisher, repository, validationResult = validationResult)

                publisher.publishCount shouldBe 1
                publisher.publishedMessageId shouldBe messageId
                publisher.publishedResult shouldBe expectedResult
                val trackingId = checkNotNull(publisher.publishedTrackingId)
                repository.findByExternalMessageId(trackingId)?.result shouldBe expectedResult
            }
        }

        "registers a metric when status publication fails" {
            val registry = SimpleMeterRegistry()
            val publisher = FakeStatusPublisher().apply {
                givenPublishingResult(Result.failure(IllegalStateException("Status publication failed")))
            }

            handleMessage(xml, publisher, metrics = CustomMetrics(registry))

            val failures = registry.get("helsemelding_incoming_messages_failed")
                .tag("error_type", ErrorTypeTag.PUBLISHING_STATUS_FAILED.value)
                .counter()
            failures.count() shouldBe 1.0
        }
    }
)

private suspend fun handleMessage(
    xml: String,
    publisher: StatusPublisher,
    repository: FakeMessageRepository = FakeMessageRepository(),
    metrics: Metrics = FakeMetrics(),
    validationResult: ValidationResult = ValidationResult.OK
) = withTimeout(5.seconds) {
    val messagePublisher = FakeMessagePublisher().apply { givenPublishingResult(buildSuccessfulPublishingResult()) }
    val validationService = FakeValidationService().apply { givenValidationResult(validationResult) }
    val service = MessageService(
        this,
        MessageProcessor(messagePublisher, FakeAttachmentClient(), MsgHeadMessageConverter(), validationService),
        MessageProcessingOutcomeRecorder(repository, metrics),
        publisher,
        metrics
    )

    service.handle(xml).join()
}
