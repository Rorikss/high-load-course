package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.github.resilience4j.retry.Retry
import io.github.resilience4j.retry.RetryConfig
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import io.github.resilience4j.kotlin.retry.executeSuspendFunction
import io.netty.channel.ConnectTimeoutException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.suspendCancellableCoroutine
import org.slf4j.LoggerFactory
import org.springframework.web.reactive.function.client.WebClient
import org.springframework.web.reactive.function.client.WebClientRequestException
import reactor.core.publisher.Mono
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.InterruptedIOException
import java.io.IOException
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.math.ceil


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val client: WebClient,
    private val token: String,
    meterRegistry: MeterRegistry,
    private val admissionP99Window: Duration,
    private val maxRetries: Int,
    private val attemptTimeout: Duration,
    private val paymentDispatchExecutor: CoroutineDispatcher,
) : PaymentExternalSystemAdapter {

    init {
        require(maxRetries >= 0) { "payment.max-retries must be non-negative" }
        require(!attemptTimeout.isZero && !attemptTimeout.isNegative) { "payment.attempt-timeout must be positive" }
    }

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests
    private val limiter = PaymentAccountLimiter(parallelRequests, rateLimitPerSec, requestAverageProcessingTime)
    private val startedAt = now()
    private val admittedCounter = admissionCounter(meterRegistry, "admitted")
    private val deadlineRejectedCounter = admissionCounter(meterRegistry, "deadline_rejected")
    private val deadlineMissedCounter = admissionCounter(meterRegistry, "deadline_missed")
    private val retryCounter = Counter.builder("payment.retry.attempts")
        .description("Number of external payment calls actually sent after the initial attempt")
        .tags("service", serviceName, "account", accountName)
        .register(meterRegistry)
    private val timeoutCounter = Counter.builder("payment.attempt.outcomes")
        .description("Number of timed out external payment attempts")
        .tags("service", serviceName, "account", accountName, "outcome", "timeout")
        .register(meterRegistry)
    private val limiterAdmittedWaitTimer = stageTimer(meterRegistry, "limiter_wait", "admitted")
    private val limiterMissedWaitTimer = stageTimer(meterRegistry, "limiter_wait", "deadline_missed")
    private val externalCallTimer = stageTimer(
        meterRegistry,
        "external_call",
        "finished",
        admissionP99Window,
    )
    private val totalSuccessTimer = totalDurationTimer(meterRegistry, "success")
    private val totalFailedTimer = totalDurationTimer(meterRegistry, "failed")
    private val totalDeadlineMissedTimer = totalDurationTimer(meterRegistry, "deadline_missed")

    init {
        Gauge.builder("payment.external.timeout.seconds", this) { it.calculateAttemptTimeout().toMillis() / 1000.0 }
            .description("Adaptive timeout budget of one HTTP attempt before the deadline cap")
            .tags("service", serviceName, "account", accountName)
            .register(meterRegistry)
    }

    override fun tryReserve(deadline: Long, executorParallelism: Int): Boolean {
        val reserved = limiter.tryReserve(deadline, processingBudget(), executorParallelism)
        if (reserved) admittedCounter.increment() else deadlineRejectedCounter.increment()
        return reserved
    }

    override fun releaseReservation() {
        limiter.releaseReservation()
    }

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()

        var totalDurationRecorded = false

        fun recordTotalDuration(timer: Timer) {
            if (!totalDurationRecorded) {
                timer.record(Duration.ofMillis(now() - paymentStartedAt))
                totalDurationRecorded = true
            }
        }

        try {
            val submittedAt = now()
            paymentESService.update(paymentId) {
                it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
            }

            val retry = Retry.of("payment-$accountName", RetryConfig.custom<ExternalSysResponse?>()
                .maxAttempts(Math.addExact(maxRetries, 1))
                .waitDuration(Duration.ZERO)
                .retryOnException { it is InterruptedIOException && now() + processingBudget().toMillis() < deadline }
                .retryOnResult { response ->
                    response != null && !response.result && response.message == "Temporary error" &&
                        now() + processingBudget().toMillis() < deadline
                }
                .build())
            var attempt = 0

            val body = retry.executeSuspendFunction {
                try {
                    val response = dispatchAndAwaitPayment(paymentId, transactionId, amount, deadline) {
                        if (attempt++ > 0) retryCounter.increment()
                    }
                    if (response == null) {
                        val rejectedAt = now()
                        paymentESService.update(paymentId) {
                            it.logSubmission(false, transactionId, rejectedAt, Duration.ofMillis(rejectedAt - paymentStartedAt))
                        }
                        paymentESService.update(paymentId) {
                            it.logProcessing(false, now(), transactionId, reason = "Payment deadline exceeded before submission.")
                        }
                        recordTotalDuration(totalDeadlineMissedTimer)
                        return@executeSuspendFunction null
                    }

                    val (status, responseBody) = response
                    if (status == 408) throw SocketTimeoutException("Provider request timeout")
                    val body = try {
                        mapper.readValue(responseBody, ExternalSysResponse::class.java)
                    } catch (e: Exception) {
                        logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: $status, reason: ${e.message}", e)
                        ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
                    }
                    logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")
                    body
                } catch (e: InterruptedIOException) {
                    timeoutCounter.increment()
                    throw e
                }
            } ?: return
            // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
            // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
            paymentESService.update(paymentId) {
                it.logProcessing(body.result, now(), transactionId, reason = body.message)
            }
            recordTotalDuration(if (body.result) totalSuccessTimer else totalFailedTimer)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            recordTotalDuration(totalFailedTimer)
            when (e) {
                is SocketTimeoutException -> {
                    logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                    }
                }

                else -> {
                    logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)

                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = e.message)
                    }
                }
            }
        }
    }

    private suspend fun dispatchAndAwaitPayment(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        deadline: Long,
        onSubmitted: () -> Unit,
    ): Pair<Int, String>? = suspendCancellableCoroutine { continuation ->
        val attemptBudget = calculateAttemptTimeout()
        val limiterStartedAt = now()
        val dispatch = Runnable {
            if (!continuation.isActive) return@Runnable

            try {
                val acquired = try {
                    limiter.acquire(deadline, processingBudget())
                } catch (e: InterruptedException) {
                    Thread.currentThread().interrupt()
                    false
                }
                val limiterWait = Duration.ofMillis(now() - limiterStartedAt)
                if (!acquired) {
                    limiterMissedWaitTimer.record(limiterWait)
                    deadlineMissedCounter.increment()
                    continuation.resume(null)
                    return@Runnable
                }

                val permitReleased = AtomicBoolean()
                fun releasePermit() {
                    if (permitReleased.compareAndSet(false, true)) limiter.release()
                }
                try {
                    if (!continuation.isActive) {
                        releasePermit()
                        return@Runnable
                    }
                    limiterAdmittedWaitTimer.record(limiterWait)
                    val timeoutMillis = minOf(attemptBudget.toMillis(), deadline - now())
                    if (timeoutMillis <= 0) throw SocketTimeoutException("Payment deadline exceeded before submission")
                    onSubmitted()

                    logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")
                    val externalStartedAt = System.nanoTime()
                    val request = paymentRequest(paymentId, transactionId, amount, timeoutMillis)
                        .doFinally {
                            releasePermit()
                            externalCallTimer.record(System.nanoTime() - externalStartedAt, TimeUnit.NANOSECONDS)
                        }
                        .toFuture()

                    // The payment coroutine resumes only when HTTP finishes.
                    continuation.invokeOnCancellation { request.cancel(false) }
                    request.whenComplete { response, failure ->
                        if (failure == null) continuation.resume(response)
                        else continuation.resumeWithException((failure as? CompletionException)?.cause ?: failure)
                    }
                } catch (e: Throwable) {
                    releasePermit()
                    throw e
                }
            } catch (e: Throwable) {
                continuation.resumeWithException(e)
            }
        }
        paymentDispatchExecutor.dispatch(continuation.context, dispatch)
    }

    private fun paymentRequest(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        timeoutMillis: Long,
    ): Mono<Pair<Int, String>> {
        val timeout = Duration.ofMillis(timeoutMillis)
        return client.post()
            .uri { uri ->
                uri.path("/external/process")
                    .queryParam("serviceName", serviceName)
                    .queryParam("token", token)
                    .queryParam("accountName", accountName)
                    .queryParam("transactionId", transactionId)
                    .queryParam("paymentId", paymentId)
                    .queryParam("amount", amount)
                    .queryParam("timeout", timeout)
                    .build()
            }
            .exchangeToMono { response ->
                response.bodyToMono(String::class.java)
                    .defaultIfEmpty("")
                    .map { response.statusCode().value() to it }
            }
            .onErrorMap(WebClientRequestException::class.java) { error ->
                when (val cause = error.cause) {
                    is ConnectTimeoutException -> SocketTimeoutException("Provider connection timeout")
                    is InterruptedIOException -> cause
                    else -> IOException(cause?.message ?: "Provider request failed")
                }
            }
            .timeout(timeout, Mono.error(SocketTimeoutException("Provider request timeout")))
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    private fun processingBudget(): Duration {
        val fallback = requestAverageProcessingTime.multipliedBy(2)
        if (now() - startedAt < admissionP99Window.toMillis()) return fallback

        val p99Millis = externalCallTimer.takeSnapshot()
            .percentileValues()
            .firstOrNull { it.percentile() == 0.99 }
            ?.value(TimeUnit.MILLISECONDS)
            ?.takeIf { it > 0.0 }
            ?: return fallback

        return Duration.ofMillis(ceil(p99Millis).toLong())
    }

    private fun calculateAttemptTimeout(): Duration {
        if (externalCallTimer.count() < 100) return attemptTimeout

        val p85Millis = externalCallTimer.takeSnapshot()
            .percentileValues()
            .firstOrNull { it.percentile() == 0.85 }
            ?.value(TimeUnit.MILLISECONDS)
            ?.takeIf { it.isFinite() && it > 0.0 }
            ?: return attemptTimeout

        val lowerBound = minOf(attemptTimeout, requestAverageProcessingTime)
        val upperBound = maxOf(attemptTimeout, requestAverageProcessingTime.multipliedBy(2))
        return Duration.ofMillis(ceil(p85Millis * 1.5).toLong())
            .coerceIn(lowerBound, upperBound)
    }

    private fun admissionCounter(meterRegistry: MeterRegistry, result: String): Counter =
        Counter.builder("payment.admission")
            .description("Payments admitted to or rejected by the account limiter")
            .tag("service", serviceName)
            .tag("account", accountName)
            .tag("result", result)
            .register(meterRegistry)

    private fun stageTimer(
        meterRegistry: MeterRegistry,
        stage: String,
        result: String,
        percentileWindow: Duration? = null,
    ): Timer {
        val builder = Timer.builder("payment.stage.duration")
            .description("Duration of a payment processing stage")
            .tags(
                "service", serviceName,
                "account", accountName,
                "stage", stage,
                "result", result,
            )
            .publishPercentileHistogram()
            .serviceLevelObjectives(*durationBuckets())

        if (percentileWindow != null) {
            builder
                .publishPercentiles(0.85, 0.99)
                .distributionStatisticExpiry(percentileWindow)
                .distributionStatisticBufferLength(1)
        }

        return builder.register(meterRegistry)
    }

    private fun totalDurationTimer(meterRegistry: MeterRegistry, result: String): Timer =
        Timer.builder("payment.total.duration")
            .description("Time from accepting a payment request to its terminal result")
            .tags(
                "service", serviceName,
                "account", accountName,
                "result", result,
            )
            .publishPercentileHistogram()
            .serviceLevelObjectives(*durationBuckets())
            .register(meterRegistry)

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

public fun now() = System.currentTimeMillis()
