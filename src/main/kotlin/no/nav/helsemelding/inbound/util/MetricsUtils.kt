package no.nav.helsemelding.inbound.util

import io.opentelemetry.api.GlobalOpenTelemetry
import no.nav.helsemelding.inbound.metrics.Metrics
import kotlin.time.measureTimedValue

private val tracer = GlobalOpenTelemetry.getTracer("no.nav.helsemelding.inbound")

internal suspend fun <T> Metrics.measureIncomingMessageProcessing(block: suspend () -> T): T =
    tracer.withSpan("Process incoming message") {
        val (result, duration) = measureTimedValue { block() }
        registerIncomingMessageProcessingDuration(duration.inWholeNanoseconds)
        result
    }
