package no.nav.helsemelding.inbound.model

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

@Serializable
data class StatusMessage(
    val status: Status,
    val reason: ProcessingResult? = null
) {
    fun toJson(): String = Json.encodeToString(this)

    @Serializable
    enum class Status {
        OK,
        REJECTED
    }

    companion object {
        fun from(result: ProcessingResult): StatusMessage = when (result) {
            ProcessingResult.SUCCESS -> StatusMessage(Status.OK)
            else -> StatusMessage(Status.REJECTED, reason = result)
        }
    }
}
