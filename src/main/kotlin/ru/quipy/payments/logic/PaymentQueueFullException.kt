package ru.quipy.payments.logic

import java.util.concurrent.RejectedExecutionException

class PaymentQueueFullException(message: String, cause: Throwable? = null) :
    RejectedExecutionException(message, cause)
