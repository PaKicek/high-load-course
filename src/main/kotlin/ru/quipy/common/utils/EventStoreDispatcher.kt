package ru.quipy.common.utils

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

@Component
class EventStoreDispatcher {
    companion object {
        val logger = LoggerFactory.getLogger(EventStoreDispatcher::class.java)

        private const val ES_EXECUTOR_THREADS = 24
        private const val ES_QUEUE_CAPACITY = 2048
        private const val MAX_MISSING_AGGREGATE_ATTEMPTS = 25
        private const val MISSING_AGGREGATE_RETRY_DELAY_MS = 20L
    }

    private val droppedTasks = AtomicLong(0)

    private val executor = ThreadPoolExecutor(
        ES_EXECUTOR_THREADS,
        ES_EXECUTOR_THREADS,
        60L,
        TimeUnit.SECONDS,
        LinkedBlockingQueue(ES_QUEUE_CAPACITY),
        NamedThreadFactory("payment-es-write-executor"),
        ThreadPoolExecutor.AbortPolicy(),
    )

    fun submit(block: () -> Unit) {
        try {
            executor.execute {
                try {
                    block()
                } catch (e: Throwable) {
                    logger.error("Event-store write task failed", e)
                }
            }
        } catch (e: RejectedExecutionException) {
            val dropped = droppedTasks.incrementAndGet()
            logger.error("Event-store write dropped (executor saturated, dropped total=$dropped)", e)
        }
    }

    fun submitWithRetryOnMissingAggregate(block: () -> Unit) {
        submit {
            var attempts = 0
            while (true) {
                try {
                    block()
                    return@submit
                } catch (e: IllegalArgumentException) {
                    attempts++
                    if (attempts >= MAX_MISSING_AGGREGATE_ATTEMPTS) {
                        logger.error("Event-store update gave up after $attempts attempts (aggregate missing?)", e)
                        return@submit
                    }
                    Thread.sleep(MISSING_AGGREGATE_RETRY_DELAY_MS)
                }
            }
        }
    }
}
