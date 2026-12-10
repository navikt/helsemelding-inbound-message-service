package no.nav.helsemelding.inbound.plugin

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
import io.ktor.server.application.ApplicationStopped
import io.ktor.server.application.install
import io.ktor.server.auth.Authentication
import io.ktor.server.auth.UserIdPrincipal
import io.ktor.server.auth.bearer
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import io.micrometer.prometheus.PrometheusConfig.DEFAULT
import io.micrometer.prometheus.PrometheusMeterRegistry
import no.nav.helsemelding.inbound.config
import kotlin.text.Charsets.ISO_8859_1

class MessageRouteSpec : StringSpec(
    {
        val xml = "<MsgHead>Spørsmål</MsgHead>"
        val token = "test-token"

        "post accepts XML and passes the decoded body to the handler" {
            val requests = listOf(
                ContentType.Application.Xml.withCharset(ISO_8859_1) to xml.toByteArray(ISO_8859_1),
                ContentType.Text.Xml to xml.encodeToByteArray()
            )

            for ((type, body) in requests) {
                val received = mutableListOf<String>()
                testMessageRoutes({ received.add(it) }) {
                    val response = client.post("/api/v1/messages") {
                        bearerAuth(token)
                        contentType(type)
                        setBody(body)
                    }

                    response.status shouldBe HttpStatusCode.Accepted
                    response.bodyAsText() shouldBe ""
                    received shouldBe listOf(xml)
                }
            }
        }

        "post rejects unauthenticated requests and unsupported content types" {
            testMessageRoutes {
                val unauthenticated = client.post("/api/v1/messages") {
                    contentType(ContentType.Application.Xml)
                    setBody(xml)
                }
                unauthenticated.status shouldBe HttpStatusCode.Unauthorized

                val unsupported = client.post("/api/v1/messages") {
                    bearerAuth(token)
                    contentType(ContentType.Text.Plain)
                    setBody(xml)
                }
                unsupported.status shouldBe HttpStatusCode.UnsupportedMediaType
            }
        }
    }
)

private fun testMessageRoutes(
    handleMessage: (String) -> Unit = { error("Unexpected message submission") },
    block: suspend ApplicationTestBuilder.() -> Unit
) =
    testApplication {
        application {
            val registry = PrometheusMeterRegistry(DEFAULT)
            monitor.subscribe(ApplicationStopped) { registry.close() }
            install(Authentication) {
                bearer(config().azureAuth.issuer) {
                    authenticate { credential -> UserIdPrincipal(credential.token) }
                }
            }
            configureOpenApi()
            configureRoutes(registry, handleMessage)
        }
        block()
    }
