package no.nav.helsemelding.inbound

import arrow.continuations.SuspendApp
import arrow.continuations.ktor.server
import arrow.core.raise.Raise
import arrow.core.raise.result
import arrow.fx.coroutines.resourceScope
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.server.application.Application
import io.ktor.server.netty.Netty
import io.ktor.utils.io.CancellationException
import io.micrometer.prometheus.PrometheusMeterRegistry
import kotlinx.coroutines.awaitCancellation
import no.nav.helsemelding.ediadapter.client.EdiAdapterClient
import no.nav.helsemelding.ediadapter.model.v3.MshConfiguration
import no.nav.helsemelding.ediadapter.model.v3.ReceiveNotificationChannel.API
import no.nav.helsemelding.ediadapter.model.v3.SetMshConfigurationsRequest
import no.nav.helsemelding.inbound.metrics.CustomMetrics
import no.nav.helsemelding.inbound.plugin.configureAuthentication
import no.nav.helsemelding.inbound.plugin.configureMetrics
import no.nav.helsemelding.inbound.plugin.configureOpenApi
import no.nav.helsemelding.inbound.plugin.configureRoutes
import no.nav.helsemelding.inbound.publisher.DialogMessagePublisher
import no.nav.helsemelding.inbound.publisher.StatusMessagePublisher
import no.nav.helsemelding.inbound.repository.ExposedMessageRepository
import no.nav.helsemelding.inbound.service.MessageOutcomeService
import no.nav.helsemelding.inbound.service.MessageProcessorService
import no.nav.helsemelding.inbound.service.MessageService
import no.nav.helsemelding.inbound.service.MessageValidationService
import no.nav.helsemelding.inbound.service.NotificationService
import no.nav.helsemelding.inbound.util.coroutineScope
import no.nav.helsemelding.messageconverter.MsgHeadMessageConverter

private val log = KotlinLogging.logger {}

fun main() = SuspendApp {
    result {
        resourceScope {
            val deps = dependencies()

            setMshConfiguration(
                deps.ediAdapterClient,
                config().ediAdapter.receiverHerId
            )

            val metrics = CustomMetrics(deps.meterRegistry)

            val messageRepository = ExposedMessageRepository(deps.database)
            val messageProcessor = MessageProcessorService(
                DialogMessagePublisher(deps.kafkaPublisher),
                deps.attachmentClient,
                MsgHeadMessageConverter(),
                MessageValidationService(deps.clamAvClient, messageRepository)
            )
            val outcomeService = MessageOutcomeService(messageRepository, metrics)
            val scope = coroutineScope(coroutineContext)
            val messageService = MessageService(
                scope,
                messageProcessor,
                outcomeService,
                StatusMessagePublisher(deps.kafkaPublisher),
                metrics
            )

            server(
                Netty,
                port = config().server.port.value,
                preWait = config().server.preWait,
                module = inboundModule(deps.meterRegistry, messageService)
            )

            val notificationService = NotificationService(
                deps.ediAdapterClient,
                messageProcessor,
                outcomeService,
                metrics,
                messageRepository
            )
            notificationService.processNotifications(scope)

            awaitCancellation()
        }
    }
        .onFailure { error -> if (error !is CancellationException) logError(error) }
}

internal fun inboundModule(
    meterRegistry: PrometheusMeterRegistry,
    messageService: MessageService
): Application.() -> Unit {
    return {
        configureMetrics(meterRegistry)
        configureAuthentication()
        configureOpenApi()
        configureRoutes(meterRegistry, messageService::handle)
    }
}

private suspend fun Raise<Throwable>.setMshConfiguration(ediAdapterClient: EdiAdapterClient, senderHerId: Int) {
    ediAdapterClient.setMshConfigurations(
        SetMshConfigurationsRequest(
            listOf(
                MshConfiguration(
                    herId = senderHerId,
                    receiveNotificationChannel = API
                )
            )
        )
    )
        .mapLeft { error -> MshConfigurationException("Unable to configure MSH: $error") }
        .bind()

    log.info { "MSH configured for herId: $senderHerId (notificationChannel: $API)" }
}

private fun logError(t: Throwable) = log.error { "Shutdown inbound-message-service due to: ${t.stackTraceToString()}" }

private class MshConfigurationException(message: String) : RuntimeException(message)
