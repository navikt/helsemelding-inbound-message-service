package no.nav.helsemelding.inbound.plugin

import io.github.smiley4.ktoropenapi.config.RouteConfig
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode

internal object MessagesApi {
    val supportedXmlContentTypes = listOf(ContentType.Application.Xml, ContentType.Text.Xml)

    val postMessageDocs: RouteConfig.() -> Unit = {
        summary = "Submit an EDI 1.0 message"
        description = "Schedules the XML message for background processing."
        request {
            body<String> {
                description = "The EDI 1.0 MsgHead XML document."
                required = true
                mediaTypes(supportedXmlContentTypes)
            }
        }
        response {
            HttpStatusCode.Accepted to {
                description = "Message scheduled for processing."
            }
            HttpStatusCode.UnsupportedMediaType to {
                description = "Content type must be application/xml or text/xml."
            }
        }
    }
}
