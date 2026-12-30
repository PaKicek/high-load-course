package ru.quipy.payments.logic

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PostConstruct
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.common.utils.EventStoreDispatcher
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.ratelimiter.RateLimiter
import ru.quipy.common.utils.ratelimiter.implementation.LeakingBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.payment.service.PaymentService
import java.time.Duration
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@Service
class OrderPayer {
    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)

        private const val MIN_RETRY_AFTER_MS = 200L
        private const val MAX_RETRY_AFTER_MS = 1000L
        private const val PAYMENT_CORE_EXECUTOR_THREADS = 256
        private const val PAYMENT_MAX_EXECUTOR_THREADS = 2048
        private const val PAYMENT_QUEUE_CAPACITY = 20_000
        private const val PAYMENT_EXECUTOR_KEEP_ALIVE_SECONDS = 60L

        private const val INGRESS_BUCKET_SECONDS = 60
        private const val INGRESS_FALLBACK_RATE_PER_SEC = 11L
        private const val MAX_TEMPORARY_ATTEMPTS = 1
        private const val CAPACITY_SAFETY_FACTOR = 1
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var eventStoreDispatcher: EventStoreDispatcher

    @Autowired
    private lateinit var meterRegistry: MeterRegistry

    private lateinit var admissionRejectCounters: Map<String, Counter>

    private val paymentExecutor = ThreadPoolExecutor(
        PAYMENT_CORE_EXECUTOR_THREADS,
        PAYMENT_MAX_EXECUTOR_THREADS,
        PAYMENT_EXECUTOR_KEEP_ALIVE_SECONDS,
        TimeUnit.SECONDS,
        LinkedBlockingQueue(PAYMENT_QUEUE_CAPACITY),
        NamedThreadFactory("payment-submission-executor"),
        CallerBlockingRejectedExecutionHandler()
    )

    private val inFlightCount = AtomicInteger(0)

    @Volatile
    private var ingressRateLimiter: RateLimiter? = null

    @PostConstruct
    fun initIngressLimiter() {
        val throughputPerSec = paymentService.totalThroughputPerMs() * 1000.0
        val rate = if (throughputPerSec > 0.0) {
            throughputPerSec.toLong().coerceAtLeast(1L)
        } else {
            INGRESS_FALLBACK_RATE_PER_SEC
        }
        val bucketSize = (rate * INGRESS_BUCKET_SECONDS).toInt().coerceAtLeast(1)
        ingressRateLimiter = LeakingBucketRateLimiter(
            rate = rate,
            window = Duration.ofSeconds(1),
            bucketSize = bucketSize,
        )
        logger.info("Ingress rate limiter initialized: rate=$rate/s bucket=$bucketSize (throughput=${"%.2f".format(throughputPerSec)} rps)")
        registerAdmissionMetrics()
    }

    private fun registerAdmissionMetrics() {
        admissionRejectCounters = listOf(
            "deadline_passed",
            "throughput_unknown",
            "avg_processing_unknown",
            "capacity_zero",
            "capacity_exhausted",
            "ingress_saturated",
            "executor_queue_full",
        ).associateWith { reason ->
            Counter.builder("payment_admission_reject_total")
                .description("Payments rejected at admission, by reason")
                .tag("reason", reason)
                .register(meterRegistry)
        }
        meterRegistry.gauge("payment_admission_inflight_count", inFlightCount) { it.get().toDouble() }
        meterRegistry.gauge("payment_admission_ingress_current", this) { self ->
            self.ingressLimiter().currentCount().toDouble()
        }
        meterRegistry.gauge("payment_executor_queue_size", paymentExecutor) { it.queue.size.toDouble() }
    }

    private fun reject(reason: String) {
        if (::admissionRejectCounters.isInitialized) {
            admissionRejectCounters[reason]?.increment()
        }
    }

    private fun ingressLimiter(): RateLimiter {
        return ingressRateLimiter ?: synchronized(this) {
            ingressRateLimiter ?: run {
                val limiter = LeakingBucketRateLimiter(
                    rate = INGRESS_FALLBACK_RATE_PER_SEC,
                    window = Duration.ofSeconds(1),
                    bucketSize = (INGRESS_FALLBACK_RATE_PER_SEC * INGRESS_BUCKET_SECONDS).toInt(),
                )
                ingressRateLimiter = limiter
                limiter
            }
        }
    }

    fun tryReserveSlot(deadline: Long): Boolean {
        val remainingMs = deadline - System.currentTimeMillis()
        if (remainingMs <= 0) { reject("deadline_passed"); return false }
        val throughputPerMs = paymentService.totalThroughputPerMs()
        if (throughputPerMs <= 0.0) { reject("throughput_unknown"); return false }
        val avgProcessingMs = paymentService.averageProcessingTimeMs()
        if (avgProcessingMs <= 0) { reject("avg_processing_unknown"); return false }

        val capacity = queueCapacity(throughputPerMs, avgProcessingMs, remainingMs)
        if (capacity <= 0) { reject("capacity_zero"); return false }

        synchronized(inFlightCount) {
            if (inFlightCount.get() >= capacity) { reject("capacity_exhausted"); return false }
            if (!ingressLimiter().tick()) { reject("ingress_saturated"); return false }
            inFlightCount.incrementAndGet()
            return true
        }
    }

    private fun queueCapacity(throughputPerMs: Double, avgProcessingMs: Long, remainingMs: Long): Long {
        val waitBudgetMs = (remainingMs - avgProcessingMs).coerceAtLeast(0L)
        return (throughputPerMs * waitBudgetMs * CAPACITY_SAFETY_FACTOR).toLong()
    }

    fun retryAfterMs(deadline: Long): Long {
        val remainingMs = deadline - System.currentTimeMillis()
        if (remainingMs <= 0) return MIN_RETRY_AFTER_MS
        val throughputPerMs = paymentService.totalThroughputPerMs()
        if (throughputPerMs <= 0.0) return MIN_RETRY_AFTER_MS
        val avgProcessingMs = paymentService.averageProcessingTimeMs()
        if (avgProcessingMs <= 0) return MIN_RETRY_AFTER_MS

        val capacity = queueCapacity(throughputPerMs, avgProcessingMs, remainingMs)
        val excess = (inFlightCount.get() - capacity).coerceAtLeast(1L)
        val waitMs = (excess / throughputPerMs).toLong()

        val maxAllowed = (remainingMs - 200L).coerceAtLeast(MIN_RETRY_AFTER_MS)
        return waitMs.coerceIn(MIN_RETRY_AFTER_MS, minOf(MAX_RETRY_AFTER_MS, maxAllowed)) + ThreadLocalRandom.current().nextLong(0L, 100L)
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        try {
            paymentExecutor.submit {
                runPaymentAttempt(paymentId, orderId, amount, createdAt, deadline, attempt = 0)
            }
        } catch (e: RejectedExecutionException) {
            inFlightCount.decrementAndGet()
            reject("executor_queue_full")
            throw PaymentQueueFullException("Payment processing queue is full", e)
        } catch (e: Exception) {
            inFlightCount.decrementAndGet()
            throw e
        }
        return createdAt
    }

    private fun runPaymentAttempt(
        paymentId: UUID,
        orderId: UUID,
        amount: Int,
        createdAt: Long,
        deadline: Long,
        attempt: Int,
    ) {
        try {
            if (attempt == 0) {
                eventStoreDispatcher.submit {
                    val createdEvent = paymentESService.create {
                        it.create(paymentId, orderId, amount)
                    }
                    logger.trace("Payment {} for order {} created.", createdEvent.paymentId, orderId)
                }
            }

            if (System.currentTimeMillis() >= deadline) {
                logger.warn("Payment {} deadline exceeded before attempt={}", paymentId, attempt)
                eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, System.currentTimeMillis(), null, reason = "Deadline exceeded")
                    }
                }
                releaseSlot()
                return
            }

            paymentService.submitPaymentRequestFuture(paymentId, amount, createdAt, deadline, attempt)
                .whenComplete { completed, ex ->
                    if (ex != null) {
                        logger.error("Payment $paymentId failed with exception on attempt=$attempt", ex)
                        releaseSlot()
                        return@whenComplete
                    }
                    if (completed == true) {
                        releaseSlot()
                        return@whenComplete
                    }

                    if (attempt >= MAX_TEMPORARY_ATTEMPTS) {
                        logger.warn("Payment {} temporary retries exhausted (attempt={})", paymentId, attempt)
                        eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                            paymentESService.update(paymentId) {
                                it.logProcessing(false, System.currentTimeMillis(), null, reason = "Temporary error retries exhausted")
                            }
                        }
                        releaseSlot()
                        return@whenComplete
                    }

                    logger.debug("Payment {} scheduling retry (attempt={} -> {})", paymentId, attempt, attempt + 1)
                    try {
                        paymentExecutor.submit {
                            runPaymentAttempt(paymentId, orderId, amount, createdAt, deadline, attempt + 1)
                        }
                    } catch (e: Exception) {
                        logger.error("Failed to schedule retry for payment $paymentId", e)
                        eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                            paymentESService.update(paymentId) {
                                it.logProcessing(false, System.currentTimeMillis(), null, reason = "Retry scheduling failed: ${e.message}")
                            }
                        }
                        releaseSlot()
                    }
                }
        } catch (e: Exception) {
            logger.error("Payment {} attempt={} failed with exception", paymentId, attempt, e)
            eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, System.currentTimeMillis(), null, reason = e.message ?: "Unknown error")
                }
            }
            releaseSlot()
        }
    }

    private fun releaseSlot() {
        inFlightCount.decrementAndGet()
    }

    fun releaseReservedSlot() {
        releaseSlot()
    }
}