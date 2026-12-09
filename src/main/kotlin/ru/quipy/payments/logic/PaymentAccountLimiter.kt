package ru.quipy.payments.logic

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import ru.quipy.common.utils.OngoingWindow
import ru.quipy.common.utils.SlidingWindowRateLimiter
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.ceil

class PaymentAccountLimiter(
    private val parallelRequests: Int,
    private val rateLimitPerSec: Int,
    private val averageProcessingTime: Duration,
) {
    private val ongoingWindow = OngoingWindow(parallelRequests)
    private val rateWindow = Duration.ofSeconds(1)
    private val rateLimiter = SlidingWindowRateLimiter(rateLimitPerSec.toLong(), rateWindow,)
    private val pendingRequests = AtomicInteger()
    private val dispatchLock = Mutex()


    fun tryReserve(deadline: Long, processingBudget: Duration, executorParallelism: Int): Boolean {
        val effectiveParallelism = minOf(parallelRequests, executorParallelism)
        val processingMillis = processingBudget.toMillis().toDouble()
        val throughputPerMillis = minOf(rateLimitPerSec / 1_000.0, effectiveParallelism / processingMillis)
        while (true) {
            val pending = pendingRequests.get()
            val rateWaitMillis = (pending / rateLimitPerSec) * rateWindow.toMillis()
            val waitingMillis = maxOf(rateWaitMillis.toDouble(), (pending + 1) / throughputPerMillis - processingMillis)
            val waitingSafetyMarginMillis = if (pending >= effectiveParallelism) 1.0 / throughputPerMillis else 0.0
            val estimatedFinish = System.currentTimeMillis() +
                ceil(waitingMillis + waitingSafetyMarginMillis).toLong() +
                processingBudget.toMillis()

            if (estimatedFinish >= deadline) return false
            if (pendingRequests.compareAndSet(pending, pending + 1)) return true
        }
    }

    fun releaseReservation() {
        check(pendingRequests.decrementAndGet() >= 0) { "Payment reservation counter became negative" }
    }

    suspend fun acquire(deadline: Long, processingBudget: Duration = averageProcessingTime): Boolean {
        val latestStart = deadline - processingBudget.toMillis()
        if (System.currentTimeMillis() >= latestStart) return false

        if (ongoingWindow.tryAcquire(0)) {
            var acquired = false
            try {
                acquired = rateLimiter.tick() && System.currentTimeMillis() < latestStart
                if (acquired) return true
            } finally {
                if (!acquired) ongoingWindow.release()
            }
        }

        return dispatchLock.withLock {
            val remaining = latestStart - System.currentTimeMillis()
            if (remaining <= 0 || !ongoingWindow.tryAcquire(remaining)) return@withLock false

            var acquired = false
            try {
                acquired = rateLimiter.tickBlocking(latestStart) && System.currentTimeMillis() < latestStart
                acquired
            } finally {
                if (!acquired) ongoingWindow.release()
            }
        }
    }

    fun release() {
        ongoingWindow.release()
    }
}
