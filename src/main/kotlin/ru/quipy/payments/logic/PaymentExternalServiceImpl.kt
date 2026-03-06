package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.*
import kotlinx.coroutines.future.await
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.selects.select
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.TokenBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.*
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit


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

        val mapper = ObjectMapper().registerKotlinModule()

        const val REQUEST_TIMEOUT_MS = 1_600L
        const val MAX_RETRIES = 2
        const val MIN_TIME_FOR_RETRY = 50L

        const val HEDGE_DELAY_MS = 100L

        private val httpClient: HttpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .executor(Executors.newFixedThreadPool(300))
            .version(HttpClient.Version.HTTP_2)
            .build()
        
        private val paymentScope = CoroutineScope(
            Executors.newFixedThreadPool(500).asCoroutineDispatcher() + SupervisorJob()
        )
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val rateLimiter = TokenBucketRateLimiter(
        rate = rateLimitPerSec,
        bucketMaxCapacity = rateLimitPerSec,
        window = 1,
        timeUnit = TimeUnit.SECONDS
    )

    private val ongoingWindowSemaphore = Semaphore(parallelRequests)

    private val expiredPaymentsCounter: Counter = Counter.builder("payment_expired_total")
        .description("Total number of payments that expired before submission due to deadline")
        .tag("account", accountName)
        .register(meterRegistry)
    
    private val retriesCounter: Counter = Counter.builder("payment_retries_total")
        .description("Total number of payment retry attempts")
        .tag("account", accountName)
        .register(meterRegistry)
    
    private val timeoutCounter: Counter = Counter.builder("payment_timeout_total")
        .description("Total number of payment timeouts")
        .tag("account", accountName)
        .register(meterRegistry)
    
    private val requestLatencyTimer: Timer = Timer.builder("payment_request_latency")
        .description("Payment request latency")
        .tag("account", accountName)
        .publishPercentiles(0.5, 0.85, 0.95, 0.99)
        .register(meterRegistry)

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        paymentScope.launch {
            performPaymentSuspend(paymentId, amount, paymentStartedAt, deadline)
        }
    }

    private suspend fun performPaymentSuspend(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val transactionId = UUID.randomUUID()
        val currentTime = now()
        
        if (currentTime >= deadline) {
            logger.error("[$accountName] Payment $paymentId expired before processing (current: $currentTime, deadline: $deadline)")
            expiredPaymentsCounter.increment()
            
            paymentESService.update(paymentId) {
                it.logSubmission(success = false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }
            
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Payment expired before submission (deadline exceeded)")
            }
            return
        }

        val timeToWait = deadline - now() - MIN_TIME_FOR_RETRY
        val acquired = withTimeoutOrNull(timeToWait) {
            ongoingWindowSemaphore.acquire()
            true
        } ?: false
        
        if (!acquired) {
            logger.warn("[$accountName] Payment $paymentId rejected: ongoing window full after waiting ${timeToWait}ms")
            expiredPaymentsCounter.increment()
            
            paymentESService.update(paymentId) {
                it.logSubmission(success = false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }
            
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Ongoing window is full after timeout")
            }
            return
        }

        try {
            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }

            logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

            executeWithHedge(paymentId, transactionId, amount, deadline, paymentStartedAt)
        } finally {
            ongoingWindowSemaphore.release()
        }
    }

    private suspend fun executeWithHedge(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        deadline: Long,
        paymentStartedAt: Long,
    ) {
        coroutineScope {
            val primary = async { doSingleRequest(paymentId, transactionId, amount, deadline) }

            val hedged = async {
                delay(HEDGE_DELAY_MS)
                if (primary.isCompleted) return@async null
                logger.info("[$accountName] Hedging payment $paymentId with second request")
                doSingleRequest(paymentId, transactionId, amount, deadline)
            }

            val first = select {
                primary.onAwait { it }
                hedged.onAwait { it }
            }
            val result = first ?: if (primary.isCompleted) hedged.await() else primary.await()
            primary.cancel()
            hedged.cancel()

            handleResult(paymentId, transactionId, amount, deadline, paymentStartedAt, result, 0)
        }
    }

    private suspend fun doSingleRequest(paymentId: UUID, transactionId: UUID, amount: Int, deadline: Long): ExternalSysResponse? {
        val timeoutMs = minOf(REQUEST_TIMEOUT_MS, (deadline - now()).coerceAtLeast(1L))
        val url = "http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount"
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .setHeader("x-idempotency-key", paymentId.toString())
            .timeout(Duration.ofMillis(timeoutMs))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()
        val requestStartTime = now()
        return try {
            val response = httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString()).await()
            requestLatencyTimer.record(now() - requestStartTime, TimeUnit.MILLISECONDS)
            try {
                mapper.readValue(response.body(), ExternalSysResponse::class.java)
            } catch (e: Exception) {
                logger.error("[$accountName] [ERROR] Failed to parse response for txId: $transactionId, payment: $paymentId: ${e.message}")
                ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
            }
        } catch (e: CancellationException) {
            null
        } catch (e: Exception) {
            val isExpectedCancellation = e.message?.contains("cancel", ignoreCase = true) == true ||
                e.message?.contains("RST_STREAM", ignoreCase = true) == true
            if (!isExpectedCancellation) {
                logger.warn("[$accountName] Request error for txId: $transactionId, payment: $paymentId: ${e.javaClass.simpleName}: ${e.message}")
            }
            null
        }
    }

    private suspend fun handleResult(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        deadline: Long,
        paymentStartedAt: Long,
        result: ExternalSysResponse?,
        retryCount: Int,
    ) {
        if (result != null) {
            logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${result.result}, message: ${result.message}")
            paymentESService.update(paymentId) {
                it.logProcessing(result.result, now(), transactionId, reason = result.message)
            }
            return
        }

        timeoutCounter.increment()
        val timeRemaining = deadline - now()
        if (retryCount < MAX_RETRIES && timeRemaining > MIN_TIME_FOR_RETRY) {
            retriesCounter.increment()
            logger.info("[$accountName] Retrying (attempt ${retryCount + 2}) for payment: $paymentId")
            val rateLimitAcquired = rateLimiter.tickWithTimeout(timeRemaining - MIN_TIME_FOR_RETRY, TimeUnit.MILLISECONDS)
            if (!rateLimitAcquired) {
                logger.warn("[$accountName] Payment $paymentId retry rejected: rate limit exceeded")
                paymentESService.update(paymentId) { it.logProcessing(false, now(), transactionId, reason = "Rate limit exceeded on retry") }
                return
            }
            executeWithHedge(paymentId, transactionId, amount, deadline, paymentStartedAt)
        } else {
            logger.warn("[$accountName] Giving up on payment $paymentId after ${retryCount + 1} attempts, remaining: ${deadline - now()}ms")
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Failed after ${retryCount + 1} attempts")
            }
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun rateLimitPerSecond() = properties.rateLimitPerSec

    override fun parallelRequests() = properties.parallelRequests

    override fun averageProcessingTime() = properties.averageProcessingTime

}

public fun now() = System.currentTimeMillis()