package no.nav.helsemelding.inbound.plugin

import arrow.core.raise.context.ensure
import arrow.raise.ktor.server.response.Response
import arrow.raise.ktor.server.routing.postOrRaise
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCall
import io.ktor.server.auth.authenticate
import io.ktor.server.auth.principal
import io.ktor.server.request.contentType
import io.ktor.server.request.receiveText
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.route
import io.ktor.server.routing.routing
import io.micrometer.prometheus.PrometheusMeterRegistry
import no.nav.helsemelding.inbound.config
import no.nav.helsemelding.inbound.service.MessageService
import no.nav.security.token.support.v3.TokenValidationContextPrincipal

private val log = KotlinLogging.logger {}
private val supportedXmlContentTypes = listOf(ContentType.Application.Xml, ContentType.Text.Xml)

internal fun Application.configureRoutes(
    registry: PrometheusMeterRegistry,
    messageService: MessageService
) {
    routing {
        internalRoutes(registry)
        authenticate(config().azureAuth.issuer) {
            externalRoutes(messageService::handle)
        }
    }
}

internal fun Route.externalRoutes(handleMessage: (String) -> Unit) =
    postOrRaise<Unit>("/messages", statusCode = HttpStatusCode.Accepted) {
        val azureAuth = config().azureAuth
        val clientId = call.clientId(azureAuth.issuer)
        ensure(clientId in azureAuth.security.clientsWithWriteAccess) {
            log.warn { "Client $clientId is not allowed to submit inbound messages" }
            Response.empty(HttpStatusCode.Forbidden)
        }

        val contentType = call.request.contentType().withoutParameters()
        ensure(contentType in supportedXmlContentTypes) {
            Response.empty(HttpStatusCode.UnsupportedMediaType)
        }

        handleMessage(call.receiveText())
    }

fun Route.internalRoutes(registry: PrometheusMeterRegistry) {
    get("/prometheus") {
        call.respond(registry.scrape())
    }
    route("/internal") {
        get("/health/liveness") {
            call.respondText("I'm alive! :)")
        }
        get("/health/readiness") {
            call.respondText("I'm ready! :)")
        }
    }
}

private fun ApplicationCall.clientId(issuer: String): String? =
    principal<TokenValidationContextPrincipal>()
        ?.context
        ?.getJwtToken(issuer)
        ?.jwtTokenClaims
        ?.get("azp") as? String
