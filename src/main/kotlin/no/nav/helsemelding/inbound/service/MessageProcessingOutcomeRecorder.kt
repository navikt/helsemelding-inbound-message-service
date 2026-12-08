package no.nav.helsemelding.inbound.service

import io.github.oshai.kotlinlogging.KotlinLogging
import no.nav.helsemelding.inbound.metrics.ErrorTypeTag
import no.nav.helsemelding.inbound.metrics.Metrics
import no.nav.helsemelding.inbound.model.MessageProcessingOutcome
import no.nav.helsemelding.inbound.model.ProcessingResult.IGNORED_APPREC
import no.nav.helsemelding.inbound.model.ProcessingResult.SUCCESS
import no.nav.helsemelding.inbound.repository.MessageRepository
import no.nav.helsemelding.inbound.util.measureIncomingMessageProcessing
import kotlin.time.Clock
import kotlin.time.Instant
import kotlin.uuid.Uuid

private val log = KotlinLogging.logger {}

class MessageProcessingOutcomeRecorder(
    private val messageRepository: MessageRepository,
    private val metrics: Metrics
) {
    suspend fun recordProcessing(
        trackingId: Uuid,
        process: suspend () -> MessageProcessingOutcome
    ): MessageProcessingOutcome = metrics.measureIncomingMessageProcessing {
        val receivedAt = Clock.System.now()
        process().also { outcome ->
            if (outcome.result != IGNORED_APPREC) {
                record(trackingId, receivedAt, outcome)
            }
        }
    }

    private suspend fun record(trackingId: Uuid, receivedAt: Instant, outcome: MessageProcessingOutcome) {
        messageRepository.save(trackingId, receivedAt, outcome)
        metrics.registerIncomingMessageReceived()

        when (val result = outcome.result) {
            SUCCESS -> log.info { "Successfully processed incoming message $trackingId" }
            else -> {
                metrics.registerIncomingMessageFailed(ErrorTypeTag.valueOf(result.name))
                log.error { "Failed processing incoming message $trackingId: $result" }
            }
        }
    }
}
