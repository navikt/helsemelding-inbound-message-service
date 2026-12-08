package no.nav.helsemelding.inbound.plugin

import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.PlainJWT
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import io.ktor.client.request.bearerAuth
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.http.withCharset
import io.ktor.server.application.Application
import io.ktor.server.application.install
import io.ktor.server.auth.Authentication
import io.ktor.server.auth.authenticate
import io.ktor.server.auth.bearer
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import no.nav.helsemelding.inbound.config
import no.nav.security.token.support.core.context.TokenValidationContext
import no.nav.security.token.support.core.jwt.JwtToken
import no.nav.security.token.support.v3.TokenValidationContextPrincipal
import kotlin.text.Charsets.ISO_8859_1
import kotlin.uuid.Uuid

class MessageRouteSpec : StringSpec(
    {
        val xml = "<MsgHead>Spørsmål</MsgHead>"
        val allowedClientToken = clientToken(config().azureAuth.security.clientsWithWriteAccess.first())

        "post accepts XML and passes the decoded body to the handler" {
            val requests = listOf(
                ContentType.Application.Xml.withCharset(ISO_8859_1) to xml.toByteArray(ISO_8859_1),
                ContentType.Text.Xml to xml.encodeToByteArray()
            )

            for ((type, body) in requests) {
                val received = mutableListOf<String>()
                testApplication {
                    application { configureAuthenticatedRoutes { received.add(it) } }

                    val response = client.post("/messages") {
                        bearerAuth(allowedClientToken)
                        contentType(type)
                        setBody(body)
                    }

                    response.status shouldBe HttpStatusCode.Accepted
                    response.bodyAsText() shouldBe ""
                    received shouldBe listOf(xml)
                }
            }
        }

        "post rejects unauthenticated or unauthorized clients and unsupported content types" {
            testApplication {
                application { configureAuthenticatedRoutes { error("Unexpected message submission") } }

                client.post("/messages").status shouldBe HttpStatusCode.Unauthorized
                for (token in listOf(clientToken(Uuid.random().toString()), clientToken(null))) {
                    val forbidden = client.post("/messages") {
                        bearerAuth(token)
                        contentType(ContentType.Application.Xml)
                        setBody(xml)
                    }
                    forbidden.status shouldBe HttpStatusCode.Forbidden
                }

                val unsupported = client.post("/messages") {
                    bearerAuth(allowedClientToken)
                    contentType(ContentType.Text.Plain)
                    setBody(xml)
                }
                unsupported.status shouldBe HttpStatusCode.UnsupportedMediaType
            }
        }
    }
)

private fun Application.configureAuthenticatedRoutes(handleMessage: (String) -> Unit) {
    val issuer = config().azureAuth.issuer
    install(Authentication) {
        bearer(issuer) {
            authenticate { credential ->
                val context = TokenValidationContext(mapOf(issuer to JwtToken(credential.token)))
                TokenValidationContextPrincipal(context)
            }
        }
    }
    routing {
        authenticate(issuer) { externalRoutes(handleMessage) }
    }
}

private fun clientToken(clientId: String?): String {
    val claims = JWTClaimsSet.Builder()
        .apply { clientId?.let { claim("azp", it) } }
        .build()
    return PlainJWT(claims).serialize()
}
