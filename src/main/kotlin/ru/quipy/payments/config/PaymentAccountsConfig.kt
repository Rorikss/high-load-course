package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.netty.channel.ChannelOption
import kotlinx.coroutines.ExecutorCoroutineDispatcher
import kotlinx.coroutines.asCoroutineDispatcher
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.client.reactive.ReactorClientHttpConnector
import org.springframework.web.reactive.function.client.WebClient
import reactor.netty.http.HttpProtocol
import reactor.netty.http.client.Http2AllocationStrategy
import reactor.netty.resources.ConnectionProvider
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.*
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.*
import java.util.concurrent.Executors


@Configuration
class PaymentAccountsConfig {
    companion object {
        private val javaClient = HttpClient.newBuilder().build()
        private val mapper = ObjectMapper().registerKotlinModule().registerModules(JavaTimeModule())
    }

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Value("\${payment.admission.p99-window:5m}")
    lateinit var admissionP99Window: Duration

    @Value("\${payment.max-retries}")
    var maxRetries: Int = 2

    @Value("\${payment.attempt-timeout:1500ms}")
    lateinit var attemptTimeout: Duration

    @Value("\${payment.provider.h2c:false}")
    var providerH2c: Boolean = false

    @Bean
    fun accounts(): List<PaymentAccountProperties> {
        val request = HttpRequest.newBuilder()
            .uri(URI("http://${paymentProviderHostPort}/external/accounts?serviceName=$serviceName&token=$token"))
            .GET()
            .build()

        val resp = javaClient.send(request, HttpResponse.BodyHandlers.ofString())

        println("\nPayment accounts list:")
        return mapper.readValue<List<PaymentAccountProperties>>(
            resp.body(),
            mapper.typeFactory.constructCollectionType(List::class.java, PaymentAccountProperties::class.java)
        )
            .filter { it.accountName in allowedAccounts }
            .map { it.copy(enabled = true) }
            .onEach(::println)
    }

    @Bean
    fun accountProperties(accounts: List<PaymentAccountProperties>): PaymentAccountProperties {
        return accounts.single()
    }

    @Bean(destroyMethod = "dispose")
    fun paymentConnections(accounts: List<PaymentAccountProperties>): ConnectionProvider {
        val parallelPayments = accounts.sumOf { it.parallelRequests }
        val pool = ConnectionProvider.builder("payments")
        if (providerH2c) {
            val connections = minOf(parallelPayments, 8)
            val streamsPerConnection = (parallelPayments - 1) / connections + 1
            pool.maxConnections(connections)
            pool.allocationStrategy(Http2AllocationStrategy.builder()
                .maxConnections(connections)
                .maxConcurrentStreams(streamsPerConnection.toLong())
                .build())
        } else {
            pool.maxConnections(parallelPayments)
        }
        return pool.build()
    }

    @Bean(destroyMethod = "close")
    fun paymentDispatchExecutor(
        @Value("\${payment.dispatch.threads:1}") threads: Int,
    ): ExecutorCoroutineDispatcher =
        Executors.newFixedThreadPool(threads, NamedThreadFactory("payment-dispatch")).asCoroutineDispatcher()

    @Bean
    fun accountAdapters(
        accounts: List<PaymentAccountProperties>,
        paymentService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
        meterRegistry: MeterRegistry,
        paymentConnections: ConnectionProvider,
        paymentDispatchExecutor: ExecutorCoroutineDispatcher,
    ): List<PaymentExternalSystemAdapter> {
        val httpClient = reactor.netty.http.client.HttpClient.create(paymentConnections)
            .protocol(if (providerH2c) HttpProtocol.H2C else HttpProtocol.HTTP11)
            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 10_000)
            .disableRetry(true)
        val client = WebClient.builder()
            .baseUrl("http://$paymentProviderHostPort")
            .clientConnector(ReactorClientHttpConnector(httpClient))
            .build()

        return accounts.map {
            PaymentExternalSystemAdapterImpl(
                it,
                paymentService,
                client,
                token,
                meterRegistry,
                admissionP99Window,
                maxRetries,
                attemptTimeout,
                paymentDispatchExecutor,
            )
        }
    }
}
