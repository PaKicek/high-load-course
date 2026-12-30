package ru.quipy.apigateway

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import ru.quipy.payments.logic.entities.CreateUserRequest
import ru.quipy.orders.entities.Order
import ru.quipy.orders.entities.OrderStatus
import ru.quipy.payments.logic.payment.entities.PaymentSubmissionDto
import ru.quipy.payments.logic.entities.User
import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.logic.OrderPayer
import java.util.*
import java.util.concurrent.RejectedExecutionException

@RestController
class APIController {
    val logger: Logger = LoggerFactory.getLogger(APIController::class.java)

    @Autowired
    private lateinit var orderRepository: OrderRepository

    @Autowired
    private lateinit var orderPayer: OrderPayer

    @PostMapping("/users")
    fun createUser(@RequestBody req: CreateUserRequest): User {
        return User(UUID.randomUUID(), req.name)
    }

    @PostMapping("/orders")
    fun createOrder(@RequestParam userId: UUID, @RequestParam price: Int): Order {
        val order = Order(
            UUID.randomUUID(),
            userId,
            System.currentTimeMillis(),
            OrderStatus.COLLECTING,
            price,
        )

        return orderRepository.save(order)
    }

    @PostMapping("/orders/{orderId}/payment")
    fun payOrder(@PathVariable orderId: UUID, @RequestParam deadline: Long): ResponseEntity<PaymentSubmissionDto> {
        if (!orderPayer.tryReserveSlot(deadline)) {
            val retryAfter = orderPayer.retryAfterMs(deadline)
            logger.warn("Rejecting payment for order $orderId with 429, Retry-After=$retryAfter")
            return ResponseEntity
                .status(HttpStatus.TOO_MANY_REQUESTS)
                .header("Retry-After", retryAfter.toString())
                .build()
        }

        val paymentId = UUID.randomUUID()
        val order = try {
            orderRepository.findById(orderId)
        } catch (e: Exception) {
            orderPayer.releaseReservedSlot()
            throw e
        } ?: run {
            orderPayer.releaseReservedSlot()
            throw IllegalArgumentException("No such order $orderId")
        }

        val createdAt = try {
            orderPayer.processPayment(orderId, order.price, paymentId, deadline)
        } catch (_: RejectedExecutionException) {
            val retryAfter = orderPayer.retryAfterMs(deadline)
            logger.warn("Payment executor rejected order $orderId, Retry-After=$retryAfter")
            return ResponseEntity
                .status(HttpStatus.TOO_MANY_REQUESTS)
                .header("Retry-After", retryAfter.toString())
                .build()
        }
        return ResponseEntity.ok(PaymentSubmissionDto(createdAt, paymentId))
    }
}