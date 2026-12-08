package no.nav.helsemelding.inbound.config

import com.sksamuel.hoplite.Masked
import com.zaxxer.hikari.HikariConfig
import io.github.nomisRev.kafka.publisher.PublisherSettings
import kotlinx.serialization.Serializable
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringSerializer
import java.util.Properties
import kotlin.time.Duration

data class Config(
    val server: Server,
    val ediAdapter: EdiAdapter,
    val azureAuth: AzureAuth,
    val kafka: Kafka,
    val database: Database,
    val clamAv: ClamAv
)

data class AzureAuth(
    val issuer: String,
    val discoveryUrl: String,
    val acceptedAudience: String,
    val security: Security
) {
    data class Security(val clientsWithWriteAccess: List<String>)
}

data class ClamAv(
    val url: String
)

data class Server(
    val port: Port,
    val preWait: Duration
)

data class EdiAdapter(
    val scope: Scope,
    val receiverHerId: Int
) {
    @JvmInline
    value class Scope(val value: String)
}

data class Kafka(
    val groupId: String,
    val bootstrapServers: String,
    val securityProtocol: SecurityProtocol,
    val keystoreType: KeystoreType,
    val keystoreLocation: KeystoreLocation,
    val keystorePassword: Masked,
    val truststoreType: TruststoreType,
    val truststoreLocation: TruststoreLocation,
    val truststorePassword: Masked,
    val topics: Topics
) {
    private val securityProtocolConfig = "security.protocol"
    private val sslKeystoreTypeConfig = "ssl.keystore.type"
    private val sslKeystoreLocationConfig = "ssl.keystore.location"
    private val sslKeystorePasswordConfig = "ssl.keystore.password"
    private val sslTruststoreTypeConfig = "ssl.truststore.type"
    private val sslTruststoreLocationConfig = "ssl.truststore.location"
    private val sslTruststorePasswordConfig = "ssl.truststore.password"

    @JvmInline
    value class SecurityProtocol(val value: String)

    @JvmInline
    value class KeystoreType(val value: String)

    @JvmInline
    value class KeystoreLocation(val value: String)

    @JvmInline
    value class TruststoreType(val value: String)

    @JvmInline
    value class TruststoreLocation(val value: String)

    fun toPublisherSettings(): PublisherSettings<String, ByteArray> =
        PublisherSettings(
            bootstrapServers = bootstrapServers,
            keySerializer = StringSerializer(),
            valueSerializer = ByteArraySerializer(),
            properties = toProperties()
        )

    private fun toProperties() = Properties()
        .apply {
            put(securityProtocolConfig, securityProtocol.value)
            put(sslKeystoreTypeConfig, keystoreType.value)
            put(sslKeystoreLocationConfig, keystoreLocation.value)
            put(sslKeystorePasswordConfig, keystorePassword.value)
            put(sslTruststoreTypeConfig, truststoreType.value)
            put(sslTruststoreLocationConfig, truststoreLocation.value)
            put(sslTruststorePasswordConfig, truststorePassword.value)
        }
}

data class Topics(
    val dialogMessage: String,
    val statusMessage: String
)

@JvmInline
value class Port(val value: Int)

data class Database(
    val url: Url,
    val username: UserName,
    val password: Masked,
    val driverClassName: DriverClassName,
    val minimumIdleConnections: MinimumIdleConnections,
    val maxLifetimeConnections: MaxLifeTimeConnections,
    val maxConnectionPoolSize: MaxConnectionPoolSize,
    val connectionTimeout: ConnectionTimeout,
    val idleConnectionTimeout: IdleConnectionTimeout,
    val cachePreparedStatements: CachePreparedStatements,
    val preparedStatementsCacheSize: PreparedStatementsCacheSize,
    val preparedStatementsCacheSqlLimit: PreparedStatementsCacheSqlLimit,
    val flyway: Flyway
) {
    @JvmInline value class Url(val value: String)

    @JvmInline value class UserName(val value: String)

    @JvmInline value class DriverClassName(val value: String)

    @JvmInline value class MinimumIdleConnections(val value: Int)

    @JvmInline value class MaxLifeTimeConnections(val value: Int)

    @JvmInline value class MaxConnectionPoolSize(val value: Int)

    @JvmInline value class ConnectionTimeout(val value: Int)

    @JvmInline value class IdleConnectionTimeout(val value: Int)

    @JvmInline value class CachePreparedStatements(val value: Boolean)

    @JvmInline value class PreparedStatementsCacheSize(val value: Int)

    @JvmInline value class PreparedStatementsCacheSqlLimit(val value: Int)

    @Serializable
    data class Flyway(val locations: String, val baselineOnMigrate: Boolean)

    fun toHikariConfig(): HikariConfig = Properties()
        .apply {
            put("jdbcUrl", url.value)
            put("username", username.value)
            put("password", password.value)
            put("driverClassName", driverClassName.value)
            put("minimumIdle", minimumIdleConnections.value)
            put("maxLifetime", maxLifetimeConnections.value)
            put("maximumPoolSize", maxConnectionPoolSize.value)
            put("connectionTimeout", connectionTimeout.value)
            put("idleTimeout", idleConnectionTimeout.value)
            put("dataSource.cachePrepStmts", cachePreparedStatements.value)
            put("dataSource.prepStmtCacheSize", preparedStatementsCacheSize.value)
            put("dataSource.prepStmtCacheSqlLimit", preparedStatementsCacheSqlLimit.value)
        }
        .let(::HikariConfig)
}
