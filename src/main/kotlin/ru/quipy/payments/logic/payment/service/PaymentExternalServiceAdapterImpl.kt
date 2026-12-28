package ru.quipy.payments.logic.payment.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Timer
import okhttp3.Call
import okhttp3.Callback
import okhttp3.ConnectionPool
import okhttp3.Dispatcher
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import java.io.IOException
import java.util.Collections
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.EventStoreDispatcher
import ru.quipy.common.utils.ratelimiter.implementation.SlidingWindowRateLimiter
import ru.quipy.common.utils.window.OngoingWindow
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.PaymentAggregateState
import ru.quipy.payments.logic.entities.ExternalSysResponse
import ru.quipy.payments.logic.payment.entities.PaymentAccountProperties
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit

class PaymentExternalServiceAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
    private val eventStoreDispatcher: EventStoreDispatcher,
) : PaymentExternalServiceAdapter {
    companion object {
        val logger: Logger? = LoggerFactory.getLogger(PaymentExternalServiceAdapter::class.java)
        val emptyBody = run {
            val content = ByteArray(0)
            content.toRequestBody(null, 0, content.size)
        }
        val mapper = ObjectMapper().registerKotlinModule()

        fun now() = System.currentTimeMillis()

        private const val RATE_LIMIT_BACKOFF_BASE_MS = 200L
        private const val RATE_LIMIT_BACKOFF_MAX_MS = 2000L
        private const val RETRY_BACKOFF_MS = 50L
        private const val MAX_TEMPORARY_RETRIES = 1
        private const val MAX_TIMEOUT_RETRIES = 2
        private const val CALL_TIMEOUT_FACTOR = 10.0
        private const val HEDGE_TOTAL_CALLS = 3
        private val HEDGE_WAIT = Duration.ZERO
        private const val WATCHDOG_GRACE_MS = 100L
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val rateLimiter = SlidingWindowRateLimiter(
        rate = rateLimitPerSec.toLong(),
        window = Duration.ofSeconds(1),
    )

    private val parallelWindow = OngoingWindow(parallelRequests)

    private val callTimeout: Duration = Duration.ofMillis(
        (requestAverageProcessingTime.toMillis() * CALL_TIMEOUT_FACTOR).toLong()
    )

    private val dispatcher = Dispatcher().apply {
        maxRequests = 20_000
        maxRequestsPerHost = 20_000
    }

    private val retryScheduler = Executors.newScheduledThreadPool(8)

    private val client = OkHttpClient.Builder()
        .protocols(listOf(Protocol.H2_PRIOR_KNOWLEDGE))
        .dispatcher(dispatcher)
        .connectTimeout(Duration.ofSeconds(5))
        .callTimeout(callTimeout)
        .readTimeout(Duration.ZERO)
        .writeTimeout(Duration.ofSeconds(10))
        .retryOnConnectionFailure(false)
        .connectionPool(ConnectionPool(500, 5, TimeUnit.MINUTES))
        .build()

    private val accountTag = Tag.of("account", accountName)

    private val incomingPaymentsCounter: Counter = Counter.builder("payment_incoming_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of incoming payment requests")
        .register(meterRegistry)

    private val outgoingRequestsCounter: Counter = Counter.builder("payment_outgoing_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of outgoing HTTP requests to the payment provider")
        .register(meterRegistry)

    private val succeededPaymentsCounter: Counter = Counter.builder("payment_succeeded_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of successfully processed payments")
        .register(meterRegistry)

    private val parallelWaitCounter: Counter = Counter.builder("payment_parallel_wait_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of attempts to acquire a parallel window slot")
        .register(meterRegistry)

    private val parallelTimeoutCounter: Counter = Counter.builder("payment_parallel_timeout_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of failed attempts to acquire a parallel window slot")
        .register(meterRegistry)

    private val rateWaitCounter: Counter = Counter.builder("payment_rate_wait_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of attempts to acquire a rate limiter permit")
        .register(meterRegistry)

    private val rateTimeoutCounter: Counter = Counter.builder("payment_rate_timeout_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Total number of failed attempts to acquire a rate limiter permit")
        .register(meterRegistry)

    private val temporaryRetryCounter: Counter = Counter.builder("payment_temporary_retry_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Number of temporary-error retries scheduled")
        .register(meterRegistry)

    private val timeoutRetryCounter: Counter = Counter.builder("payment_timeout_retry_total")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Number of provider-call timeout retries (408 / read timeout)")
        .register(meterRegistry)

    private val providerCallTimer: Timer = Timer.builder("payment_provider_call_duration")
        .tag("account", accountName)
        .tag("service", serviceName)
        .description("Duration of a single outgoing HTTP call to the payment provider")
        .publishPercentiles(0.5, 0.9, 0.95, 0.99)
        .register(meterRegistry)

    init {
        meterRegistry.gauge(
            "payment_parallel_window_queue_size",
            listOf(accountTag),
            parallelWindow,
        ) { it.awaitingQueueSize().toDouble() }

        meterRegistry.gauge(
            "payment_parallel_window_available_slots",
            listOf(accountTag),
            parallelWindow,
        ) { it.availableSlots().toDouble() }

        meterRegistry.gauge(
            "payment_rate_limiter_current_count",
            listOf(accountTag),
            rateLimiter,
        ) { it.currentCount().toDouble() }
    }

    override fun performPaymentAsyncFuture(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, attempt: Int): CompletableFuture<Boolean> {
        val future = CompletableFuture<Boolean>()
        val transactionId = UUID.randomUUID()
        eventStoreDispatcher.submitWithRetryOnMissingAggregate {
            paymentESService.update(paymentId) {
                it.logSubmission(true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }
        }
        incomingPaymentsCounter.increment()
        logger?.debug("[{}] Submitting payment request for payment {} (attempt={})", accountName, paymentId, attempt)
        executeAttempt(paymentId, amount, deadline, attempt, transactionId, 0, null, future)
        return future
    }

    private fun scheduleRetry(delayMs: Long, block: () -> Unit) {
        retryScheduler.schedule(block, delayMs, TimeUnit.MILLISECONDS)
    }

    private fun executeAttempt(
        paymentId: UUID,
        amount: Int,
        deadline: Long,
        attempt: Int,
        transactionId: UUID,
        rateLimitAttempts: Int,
        lastReason: String?,
        future: CompletableFuture<Boolean>,
    ) {
        val nowMs = now()
        val remaining = deadline - nowMs
        if (remaining <= 0) {
            val reason = lastReason ?: "Deadline exceeded"
            logger?.warn("[$accountName] Deadline exceeded for payment $paymentId (attempt=$attempt), reason=$reason")
            future.complete(true)
            eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = reason)
                }
            }
            return
        }

        val waitBudget = Duration.ofMillis(remaining)
        parallelWaitCounter.increment()
        if (!parallelWindow.tryAcquire(waitBudget)) {
            logger?.warn("[$accountName] Parallel limit wait timeout for payment $paymentId (attempt=$attempt), will retry")
            parallelTimeoutCounter.increment()
            scheduleRetry(RETRY_BACKOFF_MS) {
                executeAttempt(paymentId, amount, deadline, attempt, transactionId, rateLimitAttempts, lastReason, future)
            }
            return
        }
        rateWaitCounter.increment()
        if (!rateLimiter.tick()) {
            logger?.warn("[$accountName] Rate limiter saturated for payment $paymentId (attempt=$attempt), will retry")
            rateTimeoutCounter.increment()
            parallelWindow.release()
            scheduleRetry(RETRY_BACKOFF_MS) {
                executeAttempt(paymentId, amount, deadline, attempt, transactionId, rateLimitAttempts, lastReason, future)
            }
            return
        }
        var lanesAdmitted = 1
        repeat(HEDGE_TOTAL_CALLS - 1) {
            parallelWaitCounter.increment()
            if (!parallelWindow.tryAcquire(HEDGE_WAIT)) {
                parallelTimeoutCounter.increment()
                return@repeat
            }
            rateWaitCounter.increment()
            if (!rateLimiter.tick()) {
                rateTimeoutCounter.increment()
                parallelWindow.release()
                return@repeat
            }
            lanesAdmitted++
        }

        val race = HedgeRace(
            paymentId = paymentId,
            amount = amount,
            deadline = deadline,
            attempt = attempt,
            transactionId = transactionId,
            rateLimitAttempts = rateLimitAttempts,
            lastReason = lastReason,
            future = future,
            laneCount = lanesAdmitted,
        )

        fun buildLaneRequest(): Request {
            val laneRemaining = deadline - now()
            val laneTimeout = minOf(callTimeout, Duration.ofMillis(laneRemaining.coerceAtLeast(1)))
            return Request.Builder().run {
                url("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$laneTimeout")
                header("x-idempotency-key", transactionId.toString())
                post(emptyBody)
            }.build()
        }

        fun fireLane() {
            if (race.isSettled()) {
                parallelWindow.release()
                race.laneSkipped()
                return
            }
            val laneRemaining = deadline - now()
            if (laneRemaining <= 0) {
                parallelWindow.release()
                race.laneSkipped()
                return
            }
            val laneRequest = buildLaneRequest()
            val callStartNanos = System.nanoTime()
            outgoingRequestsCounter.increment()
            val call = client.newCall(laneRequest)
            race.registerCall(call)
            call.enqueue(object : Callback {
                override fun onFailure(call: Call, e: IOException) {
                    providerCallTimer.record(System.nanoTime() - callStartNanos, TimeUnit.NANOSECONDS)
                    parallelWindow.release()
                    race.laneFailed(call, e)
                }

                override fun onResponse(call: Call, response: Response) {
                    providerCallTimer.record(System.nanoTime() - callStartNanos, TimeUnit.NANOSECONDS)
                    parallelWindow.release()
                    try {
                        response.use {
                            race.laneResponded(call, response)
                        }
                    } catch (e: Exception) {
                        logger?.warn("[$accountName] Unexpected error in onResponse for txId: $transactionId, payment: $paymentId, error: ${e.message}")
                        race.laneExploded(call)
                    }
                }
            })
        }

        repeat(lanesAdmitted) {
            fireLane()
        }

        val watchdogDelayMs = (deadline - now()) + WATCHDOG_GRACE_MS
        if (watchdogDelayMs <= 0L) {
            race.watchdogDeadline()
        } else {
            retryScheduler.schedule({ race.watchdogDeadline() }, watchdogDelayMs, TimeUnit.MILLISECONDS)
        }
    }

    private inner class HedgeRace(
        private val paymentId: UUID,
        private val amount: Int,
        private val deadline: Long,
        private val attempt: Int,
        private val transactionId: UUID,
        private val rateLimitAttempts: Int,
        private val lastReason: String?,
        private val future: CompletableFuture<Boolean>,
        laneCount: Int,
    ) {
        private val lanesRemaining = AtomicInteger(laneCount)
        private val settled = AtomicBoolean(false)
        private val calls = Collections.synchronizedList(mutableListOf<Call>())
        private val falseBodies = Collections.synchronizedList(mutableListOf<ExternalSysResponse>())
        private val watchdogFired = AtomicBoolean(false)

        private fun isRateLimitMsg(msg: String) = msg.contains("Rate limit", ignoreCase = true)
        private fun isTemporaryMsg(msg: String) = msg.contains("Temporary error", ignoreCase = true)

        fun registerCall(call: Call) {
            calls.add(call)
        }

        fun isSettled(): Boolean = settled.get()

        fun laneSkipped() {
            lanesRemaining.decrementAndGet()
            maybeSettle()
        }

        private fun cancelLosers(except: Call?) {
            synchronized(calls) {
                for (c in calls) {
                    if (c !== except) {
                        try {
                            c.cancel()
                        } catch (_: Exception) {

                        }
                    }
                }
                calls.clear()
            }
        }

        fun laneFailed(call: Call, e: IOException) {
            calls.remove(call)
            if (e is SocketTimeoutException) {
                timeoutRetryCounter.increment()
            }
            if (settled.get()) {
                lanesRemaining.decrementAndGet()
                return
            }
            if (e.message == "Canceled") {
                lanesRemaining.decrementAndGet()
                return
            }
            if (e is SocketTimeoutException) {
                logger?.warn("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId, attempt=$attempt")
            } else {
                logger?.warn("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId, attempt=$attempt, error: ${e.message}")
            }
            lanesRemaining.decrementAndGet()
            maybeSettle()
        }

        fun laneExploded(call: Call) {
            calls.remove(call)
            lanesRemaining.decrementAndGet()
            maybeSettle()
        }

        fun laneResponded(call: Call, response: Response) {
            calls.remove(call)
            if (settled.get()) {
                lanesRemaining.decrementAndGet()
                return
            }

            if (response.code == 408) {
                timeoutRetryCounter.increment()
                logger?.warn("[$accountName] Provider timeout (408) for txId: $transactionId, payment: $paymentId, attempt=$attempt.")
                lanesRemaining.decrementAndGet()
                maybeSettle()
                return
            }

            val rawBody = response.body?.string()
            val body = try {
                mapper.readValue(rawBody, ExternalSysResponse::class.java)
            } catch (e: Exception) {
                logger?.warn("[$accountName] Parse failure for txId: $transactionId, payment: $paymentId, code: ${response.code}, body: $rawBody, error: ${e.message}")
                lanesRemaining.decrementAndGet()
                maybeSettle()
                return
            }

            if (body.result) {
                if (settled.compareAndSet(false, true)) {
                    succeededPaymentsCounter.increment()
                    logger?.debug(
                        "[{}] Payment processed for txId: {}, payment: {}, succeeded: true, attempt={}, message: {}",
                        accountName, transactionId, paymentId, attempt, body.message
                    )
                    cancelLosers(except = call)
                    future.complete(true)
                    eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                        paymentESService.update(paymentId) {
                            it.logProcessing(true, now(), transactionId, reason = body.message)
                        }
                    }
                }
                lanesRemaining.decrementAndGet()
                return
            }

            falseBodies.add(body)
            lanesRemaining.decrementAndGet()
            maybeSettle()
        }

        fun watchdogDeadline() {
            watchdogFired.set(true)
            if (!settled.compareAndSet(false, true)) {
                cancelLosers(except = null)
                return
            }
            logger?.warn("[$accountName] Watchdog fired for txId: $transactionId, payment: $paymentId (attempt=$attempt), deadline exceeded")
            cancelLosers(except = null)
            future.complete(true)
            eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = "Watchdog deadline exceeded")
                }
            }
        }

        private fun maybeSettle() {
            if (lanesRemaining.get() != 0) return
            if (!settled.compareAndSet(false, true)) return

            val temporary = falseBodies.firstOrNull { isTemporaryMsg(it.message ?: "") }
            val rateLimited = falseBodies.firstOrNull { isRateLimitMsg(it.message ?: "") }

            when {
                temporary != null && attempt >= MAX_TEMPORARY_RETRIES -> {
                    logger?.warn("[$accountName] Temporary error from provider for txId: $transactionId, payment: $paymentId, message: ${temporary.message}. Retries exhausted (attempt=$attempt). Final fail.")
                    future.complete(true)
                    eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                        paymentESService.update(paymentId) {
                            it.logProcessing(false, now(), transactionId, reason = temporary.message)
                        }
                    }
                }
                temporary != null -> {
                    temporaryRetryCounter.increment()
                    logger?.warn("[$accountName] Temporary error from provider for txId: $transactionId, payment: $paymentId, message: ${temporary.message}. Scheduling retry (attempt=${attempt + 1}).")
                    future.complete(false)
                }
                rateLimited != null -> {
                    val backoffMs = minOf(
                        RATE_LIMIT_BACKOFF_BASE_MS * (1L shl rateLimitAttempts.coerceAtMost(3)),
                        RATE_LIMIT_BACKOFF_MAX_MS,
                    )
                    logger?.warn("[$accountName] Rate limit from provider for txId: $transactionId, payment: $paymentId, message: ${rateLimited.message}. Will retry after backoff ${backoffMs}ms (in-place).")
                    scheduleRetry(backoffMs) {
                        executeAttempt(paymentId, amount, deadline, attempt, transactionId, rateLimitAttempts + 1, rateLimited.message, future)
                    }
                }
                falseBodies.isNotEmpty() -> {
                    val other = falseBodies.first()
                    logger?.warn("[$accountName] Payment returned false (non-retryable) for txId: $transactionId, payment: $paymentId, message: ${other.message}")
                    future.complete(true)
                    eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                        paymentESService.update(paymentId) {
                            it.logProcessing(false, now(), transactionId, reason = other.message)
                        }
                    }
                }
                else -> {
                    val reason = lastReason ?: "Request timeout"
                    if (attempt >= MAX_TIMEOUT_RETRIES) {
                        logger?.warn("[$accountName] Timeout/IO retries exhausted for payment $paymentId (attempt=$attempt), giving up fast")
                        future.complete(true)
                        eventStoreDispatcher.submitWithRetryOnMissingAggregate {
                            paymentESService.update(paymentId) {
                                it.logProcessing(false, now(), transactionId, reason = reason)
                            }
                        }
                        return
                    }
                    logger?.warn("[$accountName] All hedge lanes failed for txId: $transactionId, payment: $paymentId (attempt=$attempt). Retrying (attempt=${attempt + 1}).")
                    scheduleRetry(RETRY_BACKOFF_MS) {
                        executeAttempt(paymentId, amount, deadline, attempt + 1, transactionId, rateLimitAttempts, reason, future)
                    }
                }
            }
        }
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, attempt: Int): Boolean {
        return performPaymentAsyncFuture(paymentId, amount, paymentStartedAt, deadline, attempt).get()
    }

    override fun price() = properties.price
    override fun isEnabled() = properties.enabled
    override fun throughputPerMs(): Double {
        val accountThroughputRps = minOf(
            rateLimitPerSec.toDouble(),
            parallelRequests.toDouble() / requestAverageProcessingTime.toMillis() * 1000.0
        )
        return accountThroughputRps / 1000.0
    }
    override fun averageProcessingTimeMs(): Long = requestAverageProcessingTime.toMillis()
    override fun name() = properties.accountName
}