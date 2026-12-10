package no.nav.helsemelding.inbound.model

import kotlin.uuid.Uuid

data class MessageProcessingOutcome(
    val result: ProcessingResult,
    val contentHash: String?,
    val messageId: Uuid? = null
)
