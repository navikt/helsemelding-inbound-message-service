package no.nav.helsemelding.inbound.plugin

import io.github.smiley4.ktoropenapi.OpenApi
import io.github.smiley4.ktoropenapi.config.AuthScheme
import io.github.smiley4.ktoropenapi.config.AuthType
import io.github.smiley4.ktoropenapi.config.OutputFormat.JSON
import io.ktor.server.application.Application
import io.ktor.server.application.install

internal fun Application.configureOpenApi() {
    install(OpenApi) {
        info {
            title = "Inbound Message Service API"
            version = "1.0.0"
            description = "Receives incoming EDI 1.0 messages."
        }
        security {
            securityScheme("bearerAuth") {
                type = AuthType.HTTP
                scheme = AuthScheme.BEARER
                bearerFormat = "JWT"
            }
            defaultSecuritySchemeNames("bearerAuth")
            defaultUnauthorizedResponse {
                description = "Missing or invalid Entra ID bearer token."
            }
        }
        pathFilter = { _, url -> url.firstOrNull() == "api" }
        outputFormat = JSON
    }
}
