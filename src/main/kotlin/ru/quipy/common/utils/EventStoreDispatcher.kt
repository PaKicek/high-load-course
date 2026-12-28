package ru.quipy.common.utils

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionHandler
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

@Component
class EventStoreDispatcher {
    companion object {
        val logger = LoggerFactory.getLogger(EventStoreDispatcher::class.java)

        private const val ES_EXECUTOR_THREADS = 48
        private const val ES_QUEUE_CAPACITY = 4096
        private const val DROP_LOG_EVERY = 10_000L
        private const val FAIL_LOG_EVERY = 10_000L
    }

    private val droppedTasks = AtomicLong(0)
    private val failedTasks = AtomicLong(0)

    private val rejectionHandler = RejectedExecutionHandler { _, _ ->
        val total = droppedTasks.incrementAndGet()
        if (total == 1L || total % DROP_LOG_EVERY == 0L) {
            logger.warn("Event-store write dropped (executor saturated); total dropped={}", total)
        }
    }

    private val executor = ThreadPoolExecutor(
        ES_EXECUTOR_THREADS,
        ES_EXECUTOR_THREADS,
        60L,
        TimeUnit.SECONDS,
        LinkedBlockingQueue(ES_QUEUE_CAPACITY),
        NamedThreadFactory("payment-es-write-executor"),
        rejectionHandler,
    )

    fun submit(block: () -> Unit) {
        executor.execute {
            try {
                block()
            } catch (e: Throwable) {
                val total = failedTasks.incrementAndGet()
                if (total == 1L || total % FAIL_LOG_EVERY == 0L) {
                    logger.warn("Event-store write task failed (total={}): {}", total, e.message)
                }
            }
        }
    }

    fun submitBestEffort(block: () -> Unit) {
        submit(block)
    }
}
