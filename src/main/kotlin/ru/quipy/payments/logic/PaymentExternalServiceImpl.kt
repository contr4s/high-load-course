package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.github.resilience4j.circuitbreaker.CallNotPermittedException
import io.github.resilience4j.circuitbreaker.CircuitBreaker
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.OngoingWindow
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.math.ceil
import kotlin.math.max
import kotlin.math.min


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val emptyBody = RequestBody.create(null, ByteArray(0))
        val mapper = ObjectMapper().registerKotlinModule()

        private const val CB_WINDOW_SIZE = 200
        private const val CB_MIN_CALLS = 50
        private const val CB_FAILURE_RATE_THRESHOLD = 20.0f
        private const val CB_SLOW_CALL_RATE_THRESHOLD = 50.0f
        private const val CB_OPEN_WAIT_MS = 2_000L
        private const val CB_HALF_OPEN_TEST_CALLS = 10
        private const val REQUEST_TIMEOUT_MULTIPLIER = 8L
        private const val MIN_REQUEST_TIMEOUT_MS = 300L
        private const val CALL_TIMEOUT_BUFFER_MS = 200L
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val averageProcessingMillis = max(1L, properties.averageProcessingTime.toMillis())
    private val parallelRequests = properties.parallelRequests

    private val requestTimeoutMs = max(MIN_REQUEST_TIMEOUT_MS, averageProcessingMillis * REQUEST_TIMEOUT_MULTIPLIER)

    private val client = OkHttpClient.Builder()
        .connectTimeout(requestTimeoutMs, TimeUnit.MILLISECONDS)
        .readTimeout(requestTimeoutMs, TimeUnit.MILLISECONDS)
        .writeTimeout(requestTimeoutMs, TimeUnit.MILLISECONDS)
        .callTimeout(requestTimeoutMs + CALL_TIMEOUT_BUFFER_MS, TimeUnit.MILLISECONDS)
        .build()

    private val circuitBreaker: CircuitBreaker = CircuitBreaker.of(
        "$serviceName-$accountName",
        CircuitBreakerConfig.custom()
            .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
            .slidingWindowSize(CB_WINDOW_SIZE)
            .minimumNumberOfCalls(CB_MIN_CALLS)
            .failureRateThreshold(CB_FAILURE_RATE_THRESHOLD)
            .slowCallRateThreshold(CB_SLOW_CALL_RATE_THRESHOLD)
            .slowCallDurationThreshold(Duration.ofMillis(requestTimeoutMs))
            .waitDurationInOpenState(Duration.ofMillis(CB_OPEN_WAIT_MS))
            .permittedNumberOfCallsInHalfOpenState(CB_HALF_OPEN_TEST_CALLS)
            .automaticTransitionFromOpenToHalfOpenEnabled(true)
            .build()
    )

    private val rateLimiter = SlidingWindowRateLimiter(
        rate = rateLimitPerSec.toLong(),
        window = Duration.ofSeconds(1)
    )

    private val ongoingWindow = OngoingWindow(maxWinSize = parallelRequests)

    private val expiredPaymentsCounter: Counter = Counter.builder("payment_expired_total")
        .description("Total number of payments that expired before submission due to deadline")
        .tag("account", accountName)
        .register(meterRegistry)

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()
        val currentTime = now()
        if (currentTime >= deadline) {
            logger.error("[$accountName] Payment $paymentId expired before rate limiter (current: $currentTime, deadline: $deadline)")
            expiredPaymentsCounter.increment()
            
            paymentESService.update(paymentId) {
                it.logSubmission(success = false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }
            
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Payment expired before submission (deadline exceeded)")
            }
            return
        }

        if (!circuitBreaker.tryAcquirePermission()) {
            logger.warn("[$accountName] Circuit breaker is OPEN, skip payment $paymentId")

            paymentESService.update(paymentId) {
                it.logSubmission(success = false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }

            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Payment rejected: circuit breaker is open")
            }
            return
        }

        rateLimiter.tickBlocking()

        // Проверяем deadline после ожидания в rate limiter
        val afterRateLimiterTime = now()
        if (afterRateLimiterTime >= deadline) {
            expiredPaymentsCounter.increment()
            
            paymentESService.update(paymentId) {
                it.logSubmission(success = false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }
            
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Payment expired after rate limiter wait (deadline exceeded)")
            }
            return
        }

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

        ongoingWindow.acquire()
        val callStartedAt = now()
        
        try {
            val request = Request.Builder().run {
                url("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount")
                post(emptyBody)
            }.build()

            client.newCall(request).execute().use { response ->
                val body = try {
                    mapper.readValue(response.body?.string(), ExternalSysResponse::class.java)
                } catch (e: Exception) {
                    logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.code}, reason: ${response.body?.string()}")
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(),false, e.message)
                }

                logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")

                if (body.result) {
                    circuitBreaker.onSuccess(now() - callStartedAt, TimeUnit.MILLISECONDS)
                } else {
                    circuitBreaker.onError(
                        now() - callStartedAt,
                        TimeUnit.MILLISECONDS,
                        RuntimeException(body.message ?: "External payment returned unsuccessful result")
                    )
                }

                // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
                // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
                paymentESService.update(paymentId) {
                    it.logProcessing(body.result, now(), transactionId, reason = body.message)
                }
            }
        } catch (e: Exception) {
            when (e) {
                is SocketTimeoutException -> {
                    circuitBreaker.onError(now() - callStartedAt, TimeUnit.MILLISECONDS, e)
                    logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                    }
                }

                is CallNotPermittedException -> {
                    logger.warn("[$accountName] Circuit breaker rejected call for payment $paymentId")
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Payment rejected: circuit breaker is open")
                    }
                }

                else -> {
                    circuitBreaker.onError(now() - callStartedAt, TimeUnit.MILLISECONDS, e)
                    logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)

                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = e.message)
                    }
                }
            }
        } finally {
            ongoingWindow.release()
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()