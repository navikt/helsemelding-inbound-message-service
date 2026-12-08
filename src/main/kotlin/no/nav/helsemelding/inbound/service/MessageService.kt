package no.nav.helsemelding.inbound.service

import arrow.core.Either
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import no.nav.helsemelding.inbound.metrics.ErrorTypeTag
import no.nav.helsemelding.inbound.metrics.Metrics
import no.nav.helsemelding.inbound.publisher.StatusPublisher
import kotlin.uuid.Uuid

private val log = KotlinLogging.logger {}

internal class MessageService(
    private val scope: CoroutineScope,
    private val messageProcessor: MessageProcessor,
    private val outcomeRecorder: MessageProcessingOutcomeRecorder,
    private val statusPublisher: StatusPublisher,
    private val metrics: Metrics
) {
    fun handle(xml: String): Job = scope.launch(Dispatchers.IO) {
        val trackingId = Uuid.random()
        Either.catch {
            outcomeRecorder.recordProcessing(trackingId) { messageProcessor.process(xml) }
        }
            .onLeft { failure ->
                log.error(failure) { "Failed processing submitted message with tracking id: $trackingId" }
            }
            .onRight { outcome ->
                outcome.messageId?.let { messageId ->
                    statusPublisher.publish(messageId, outcome.result, trackingId)
                        .onFailure { metrics.registerIncomingMessageFailed(ErrorTypeTag.PUBLISHING_STATUS_FAILED) }
                }
            }
    }
}
