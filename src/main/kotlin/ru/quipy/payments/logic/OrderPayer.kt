package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentSubmittedEvent
import java.time.Duration
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(
    @Value("\${payment.queue-capacity:8000}") queueCapacity: Int,
    @Value("\${payment.service-name}") serviceName: String,
    meterRegistry: MeterRegistry,
    private val accountProperties: PaymentAccountProperties,
) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var paymentAccounts: List<PaymentExternalSystemAdapter>

    private val paymentExecutor = ThreadPoolExecutor(
        32, 32, 0L, TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy(),
    )
    private val paymentScope = CoroutineScope(SupervisorJob() + paymentExecutor.asCoroutineDispatcher())
    private val pendingPaymentCapacity = Math.addExact(queueCapacity, accountProperties.parallelRequests)
    private val pendingPayments = Semaphore(pendingPaymentCapacity)

    @PreDestroy
    fun stop() {
        paymentScope.cancel()
        paymentExecutor.shutdown()
    }

    init {
        Gauge.builder("payment.executor.queue.size", paymentExecutor) { it.queue.size.toDouble() }
            .description("Number of payment tasks waiting in the executor queue")
            .tag("service", serviceName)
            .register(meterRegistry)
        Gauge.builder("payment.pending", pendingPayments) {
            (pendingPaymentCapacity - it.availablePermits).toDouble()
        }
            .description("Number of payment slots in use, including waiting and running payments")
            .tag("service", serviceName)
            .register(meterRegistry)
    }

    private val queueWaitTimer = Timer.builder("payment.stage.duration")
        .description("Duration of a payment processing stage")
        .tags(
            "service", serviceName,
            "account", "all",
            "stage", "executor_queue",
            "result", "started",
        )
        .publishPercentileHistogram()
        .serviceLevelObjectives(*durationBuckets())
        .register(meterRegistry)

    fun reservePayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long, receivedAt: Long): Job {
        val paymentAccount = paymentAccounts.single()
        if (!pendingPayments.tryAcquire()) {
            throw RejectedExecutionException("Payment queue is full")
        }
        if (!paymentAccount.tryReserve(deadline, accountProperties.parallelRequests)) {
            pendingPayments.release()
            throw RejectedExecutionException("Payment cannot be completed before deadline")
        }

        val payment = paymentScope.launch(start = CoroutineStart.LAZY) {
            val submittedAt = System.currentTimeMillis()
            val spentInQueue = Duration.ofMillis(submittedAt - receivedAt)
            queueWaitTimer.record(spentInQueue)

            val transactionId = UUID.randomUUID()
            paymentESService.create { state ->
                listOf(
                    state.create(paymentId, orderId, amount),
                    PaymentSubmittedEvent(
                        paymentId = paymentId,
                        success = true,
                        orderId = orderId,
                        transactionId = transactionId,
                        startedAt = submittedAt,
                        spentInQueueDuration = spentInQueue,
                    ),
                )
            }
            logger.trace("Payment $paymentId for order $orderId created.")

            paymentService.submitPaymentRequest(paymentId, transactionId, amount, receivedAt, deadline)
        }
        payment.invokeOnCompletion {
            paymentAccount.releaseReservation()
            pendingPayments.release()
        }
        return payment
    }

    private fun durationBuckets(): Array<Duration> = arrayOf(
        Duration.ofMillis(100),
        Duration.ofSeconds(1),
        Duration.ofSeconds(5),
        Duration.ofSeconds(10),
        Duration.ofSeconds(20),
        Duration.ofSeconds(30),
        Duration.ofSeconds(40),
        Duration.ofSeconds(50),
        Duration.ofSeconds(60),
    )
}
