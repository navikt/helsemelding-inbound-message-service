package no.nav.helsemelding.inbound.plugin

import io.ktor.server.application.Application
import io.ktor.server.application.install
import io.ktor.server.auth.Authentication
import no.nav.helsemelding.inbound.config
import no.nav.security.token.support.v3.IssuerConfig
import no.nav.security.token.support.v3.TokenSupportConfig
import no.nav.security.token.support.v3.tokenValidationSupport

fun Application.configureAuthentication() {
    val azureAuth = config().azureAuth
    install(Authentication) {
        tokenValidationSupport(
            name = azureAuth.issuer,
            config = TokenSupportConfig(
                IssuerConfig(
                    name = azureAuth.issuer,
                    discoveryUrl = azureAuth.discoveryUrl,
                    acceptedAudience = listOf(azureAuth.acceptedAudience)
                )
            )
        )
    }
}
