package no.nav.helsemelding.inbound.plugin

import io.github.smiley4.ktoropenapi.openApi
import io.github.smiley4.ktoropenapi.post
import io.github.smiley4.ktorswaggerui.swaggerUI
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.auth.authenticate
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
import no.nav.helsemelding.inbound.plugin.MessagesApi.postMessageDocs
import no.nav.helsemelding.inbound.plugin.MessagesApi.supportedXmlContentTypes

internal fun Application.configureRoutes(
    registry: PrometheusMeterRegistry,
    handleMessage: (String) -> Unit
) {
    routing {
        swaggerRoutes()
        internalRoutes(registry)
        authenticate(config().azureAuth.issuer) {
            externalRoutes(handleMessage)
        }
    }
}

private fun Route.swaggerRoutes() {
    route("api.json") {
        openApi()
    }
    route("swagger") {
        swaggerUI("/api.json")
    }
}

private fun Route.externalRoutes(handleMessage: (String) -> Unit) {
    route("/api/v1") {
        post("/messages", postMessageDocs) {
            when (call.request.contentType().withoutParameters()) {
                in supportedXmlContentTypes -> {
                    handleMessage(call.receiveText())
                    call.respond(HttpStatusCode.Accepted)
                }

                else -> call.respond(HttpStatusCode.UnsupportedMediaType)
            }
        }
    }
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
