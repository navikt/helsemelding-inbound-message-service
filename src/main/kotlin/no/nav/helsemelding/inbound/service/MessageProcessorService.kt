package no.nav.helsemelding.inbound.service

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.raise.either
import arrow.core.raise.ensure
import io.github.oshai.kotlinlogging.KotlinLogging
import no.nav.helsemelding.attachmentclient.AttachmentClient
import no.nav.helsemelding.inbound.model.MessageProcessingOutcome
import no.nav.helsemelding.inbound.model.ProcessingResult
import no.nav.helsemelding.inbound.model.ProcessingResult.CALCULATING_CONTENT_HASH_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.DUPLICATE_MESSAGE_DETECTED
import no.nav.helsemelding.inbound.model.ProcessingResult.EXTRACTING_MESSAGE_ID_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.IGNORED_APPREC
import no.nav.helsemelding.inbound.model.ProcessingResult.PUBLISHING_TO_KAFKA_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.SAVING_ATTACHMENTS_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.SPLITTING_MESSAGE_FAILED
import no.nav.helsemelding.inbound.model.ProcessingResult.SUCCESS
import no.nav.helsemelding.inbound.publisher.MessagePublisher
import no.nav.helsemelding.inbound.util.toEither
import no.nav.helsemelding.messageconverter.MsgHeadMessageConverter
import no.nav.helsemelding.messageconverter.XmlMessageClassifier.isAppRec
import no.nav.helsemelding.messageconverter.model.SplitMessage
import kotlin.uuid.Uuid
import no.nav.helsemelding.attachmentmodel.model.Attachment as ClientAttachment
import no.nav.helsemelding.messageconverter.model.Attachment as ConverterAttachment

private val log = KotlinLogging.logger {}

class MessageProcessorService(
    private val messagePublisher: MessagePublisher,
    private val attachmentClient: AttachmentClient,
    private val messageConverter: MsgHeadMessageConverter,
    private val validationService: ValidationService
) {
    suspend fun process(xml: String): MessageProcessingOutcome = either {
        ensure(!isAppRec(xml).getOrElse { false }) { IGNORED_APPREC }

        val messageId = extractMessageId(xml).bind()
        calculateContentHash(messageId, xml)
            .map { contentHash -> prepareAndPublishMessage(messageId, xml, contentHash) }
            .getOrElse { MessageProcessingOutcome(it, contentHash = null, messageId = messageId) }
    }
        .getOrElse { MessageProcessingOutcome(it, null) }

    private fun extractMessageId(xml: String): Either<ProcessingResult, Uuid> =
        messageConverter.extractMessageId(xml)
            .mapLeft { EXTRACTING_MESSAGE_ID_FAILED }

    private fun calculateContentHash(messageId: Uuid, xml: String): Either<ProcessingResult, String> =
        messageConverter.calculateContentHash(xml)
            .onLeft { log.error { "Failed calculating content hash for message $messageId" } }
            .mapLeft { CALCULATING_CONTENT_HASH_FAILED }

    private suspend fun prepareAndPublishMessage(
        messageId: Uuid,
        xml: String,
        contentHash: String
    ): MessageProcessingOutcome {
        val result = either {
            val splitMessage = splitAttachments(messageId, xml).bind()
            validateMessage(messageId, splitMessage, contentHash).bind()
            saveAttachments(messageId, splitMessage.attachments).bind()
            publishMessage(messageId, splitMessage).bind()
            SUCCESS
        }
            .getOrElse { it }

        return when (result) {
            SUCCESS, DUPLICATE_MESSAGE_DETECTED -> MessageProcessingOutcome(result, contentHash, messageId)
            else -> MessageProcessingOutcome(result, contentHash = null, messageId = messageId)
        }
    }

    private fun splitAttachments(messageId: Uuid, xml: String): Either<ProcessingResult, SplitMessage> =
        messageConverter.splitAttachments(xml)
            .onLeft { log.error { "Failed splitting document for $messageId" } }
            .mapLeft { SPLITTING_MESSAGE_FAILED }

    private suspend fun validateMessage(
        messageId: Uuid,
        message: SplitMessage,
        contentHash: String
    ): Either<ProcessingResult, Unit> = either {
        val validationResult = validationService.validate(message, messageId, contentHash)
        validationResult.processingResult?.let { failure ->
            log.error { "Validation failed for message $messageId: $validationResult" }
            raise(failure)
        }
    }

    private suspend fun saveAttachments(
        messageId: Uuid,
        attachments: List<ConverterAttachment>
    ): Either<ProcessingResult, Unit> = either {
        if (attachments.isNotEmpty()) {
            val clientAttachments = attachments.map {
                ClientAttachment(
                    description = it.description,
                    contentType = it.contentType,
                    contentBase64 = it.contentBase64
                )
            }
            attachmentClient.saveAttachments(messageId, clientAttachments)
                .toEither(SAVING_ATTACHMENTS_FAILED) { "Failed saving attachments for $messageId" }
                .bind()
        }
    }

    private suspend fun publishMessage(messageId: Uuid, message: SplitMessage): Either<ProcessingResult, Unit> =
        messagePublisher.publish(
            messageId.toString(),
            message.messageWithoutAttachmentsXml.toByteArray(Charsets.UTF_8),
            message.attachments.size
        )
            .toEither(PUBLISHING_TO_KAFKA_FAILED) { "Failed publishing message $messageId to Kafka" }

    private fun Result<*>.toEither(
        failureResult: ProcessingResult,
        errorMessage: () -> String
    ): Either<ProcessingResult, Unit> = toEither()
        .onLeft { failure -> log.error(failure) { errorMessage() } }
        .mapLeft { failureResult }
        .map { }
}
