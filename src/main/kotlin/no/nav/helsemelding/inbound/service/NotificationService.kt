package no.nav.helsemelding.inbound.service

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.getOrElse
import arrow.core.raise.either
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import no.nav.helsemelding.ediadapter.client.EdiAdapterClient
import no.nav.helsemelding.ediadapter.model.v3.AppRecStatus
import no.nav.helsemelding.ediadapter.model.v3.DeleteNotificationsRequest
import no.nav.helsemelding.ediadapter.model.v3.MarkAsDownloadedRequest
import no.nav.helsemelding.ediadapter.model.v3.NotificationType.NEW_MESSAGE
import no.nav.helsemelding.ediadapter.model.v3.NotificationType.REFUSED_MESSAGE
import no.nav.helsemelding.ediadapter.model.v3.PostAppRecRequest
import no.nav.helsemelding.ediadapter.model.v3.UnreadNotification
import no.nav.helsemelding.inbound.config
import no.nav.helsemelding.inbound.metrics.ErrorTypeTag
import no.nav.helsemelding.inbound.metrics.Metrics
import no.nav.helsemelding.inbound.model.MessageProcessingOutcome
import no.nav.helsemelding.inbound.model.ProcessingResult
import no.nav.helsemelding.inbound.model.ProcessingResult.DECODING_BUSINESS_DOCUMENT_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.MARKING_MESSAGE_AS_DOWNLOADED_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.RETRIEVING_BUSINESS_DOCUMENT_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.SENDING_APPREC_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.SUCCESS
import no.nav.helsemelding.inbound.repository.MessageRepository
import java.util.Base64
import kotlin.uuid.Uuid

private val log = KotlinLogging.logger {}

class NotificationService(
    private val ediAdapterClient: EdiAdapterClient,
    private val messageProcessor: MessageProcessor,
    private val outcomeRecorder: MessageProcessingOutcomeRecorder,
    private val metrics: Metrics,
    private val messageRepository: MessageRepository
) {
    fun processNotifications(scope: CoroutineScope): Job {
        val herId = config().ediAdapter.receiverHerId
        log.info { "Starting unread notification stream for herId: $herId" }
        return ediAdapterClient.streamUnreadNotifications(herId)
            .onEach { result ->
                result
                    .onLeft { throw NotificationProcessingException("Notification stream failed for herId $herId: $it") }
                    .onRight { processNotification(it) }
            }
            .flowOn(Dispatchers.IO)
            .launchIn(scope)
    }

    internal suspend fun processNotification(notification: UnreadNotification) {
        when (notification.type) {
            NEW_MESSAGE -> {
                processNewMessageNotification(notification)
                deleteNotification(notification.notificationId)
            }
            REFUSED_MESSAGE -> {
                processRefusedMessageNotification(notification)
                deleteNotification(notification.notificationId)
            }
            else -> Unit // Status notifications belong to outbound-message-service.
        }
    }

    private suspend fun processNewMessageNotification(notification: UnreadNotification) {
        val externalMessageId = notification.relatedMessageId
        when {
            externalMessageId == null -> {
                log.error { "New message notification ${notification.notificationId} has no related message ID" }
                metrics.registerIncomingMessageFailed(ErrorTypeTag.MISSING_EXTERNAL_MESSAGE_ID)
            }
            messageRepository.findByExternalMessageId(externalMessageId) == null -> {
                outcomeRecorder.recordProcessing(externalMessageId) {
                    processNewMessage(externalMessageId, notification.notificationReceiverHerId)
                }
            }
        }
    }

    private suspend fun processNewMessage(externalMessageId: Uuid, receiverHerId: Int): MessageProcessingOutcome = either {
        val xml = fetchBusinessDocument(externalMessageId).bind()
        val outcome = messageProcessor.process(xml)
        if (outcome.result == SUCCESS) {
            markMessageAsDownloaded(externalMessageId, receiverHerId).bind()
            sendAppRec(externalMessageId, receiverHerId).bind()
        }
        outcome
    }
        .getOrElse { MessageProcessingOutcome(it, null) }

    private fun processRefusedMessageNotification(notification: UnreadNotification) {
        log.warn { "Incoming message refused: notificationId=${notification.notificationId} externalMessageId=${notification.relatedMessageId}" }
        metrics.registerIncomingMessageRefused()
    }

    private suspend fun fetchBusinessDocument(externalMessageId: Uuid): Either<ProcessingResult, String> =
        ediAdapterClient.getBusinessDocument(externalMessageId)
            .onLeft { log.error { "Failed retrieving document for $externalMessageId: $it" } }
            .mapLeft { RETRIEVING_BUSINESS_DOCUMENT_FAILED }
            .flatMap { decodeBusinessDocument(externalMessageId, it.businessDocument) }

    private fun decodeBusinessDocument(externalMessageId: Uuid, base64: String): Either<ProcessingResult, String> =
        Either.catch {
            Base64.getDecoder().decode(base64).toString(Charsets.UTF_8)
        }
            .onLeft { failure -> log.error(failure) { "Invalid Base64 document for $externalMessageId" } }
            .mapLeft { DECODING_BUSINESS_DOCUMENT_FAILED }

    private suspend fun markMessageAsDownloaded(
        externalMessageId: Uuid,
        receiverHerId: Int
    ): Either<ProcessingResult, Unit> =
        ediAdapterClient.markMessageAsDownloaded(externalMessageId, MarkAsDownloadedRequest(receiverHerId))
            .onLeft { log.error { "Failed marking message $externalMessageId as downloaded: $it" } }
            .mapLeft { MARKING_MESSAGE_AS_DOWNLOADED_FAILED }

    private suspend fun sendAppRec(externalMessageId: Uuid, receiverHerId: Int): Either<ProcessingResult, Unit> {
        // TODO: Send AppRec after feedback from fagsystem instead of immediately after publication.
        return ediAdapterClient.postApprec(
            externalMessageId,
            PostAppRecRequest(
                appRecSenderHerId = receiverHerId,
                appRecStatus = AppRecStatus.OK
            )
        )
            .onLeft { log.error { "Failed sending AppRec for $externalMessageId: $it" } }
            .mapLeft { SENDING_APPREC_FAILED }
            .map { }
    }

    private suspend fun deleteNotification(notificationId: Uuid) {
        ediAdapterClient.deleteNotifications(DeleteNotificationsRequest(listOf(notificationId)))
            .onLeft { failure ->
                log.error { "Failed deleting notification $notificationId: $failure" }
                metrics.registerIncomingMessageFailed(ErrorTypeTag.DELETING_NOTIFICATION_FAILED)
            }
            .onRight { log.info { "Successfully deleted notification $notificationId" } }
    }
}

internal class NotificationProcessingException(message: String, cause: Throwable? = null) :
    RuntimeException(message, cause)
