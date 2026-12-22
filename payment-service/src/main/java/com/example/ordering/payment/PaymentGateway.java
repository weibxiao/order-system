package com.example.ordering.payment;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Client for the (simulated) external payment provider. Replace the bodies with a real HTTP call.
 *
 * Resilience layering: Retry(CircuitBreaker(call)). Technical exceptions are retried with exponential back-off and
 * recorded by the breaker; once it opens, calls fail fast (CallNotPermittedException is not retried). Whatever survives
 * ends up in the fallback. The order id doubles as an idempotency key so a retried charge cannot double-bill.
 */
@Component
public class PaymentGateway {

    private static final Logger log = LoggerFactory.getLogger(PaymentGateway.class);

    public record ChargeResult(boolean approved, String reference, String reason) {}

    private final double failureRate;
    private final BigDecimal declineAbove;

    public PaymentGateway(@Value("${payment.gateway.failure-rate:0.0}") double failureRate,
                          @Value("${payment.gateway.decline-above:10000}") BigDecimal declineAbove) {
        this.failureRate = failureRate;
        this.declineAbove = declineAbove;
    }

    @Retry(name = "paymentGateway", fallbackMethod = "chargeFallback")
    @CircuitBreaker(name = "paymentGateway")
    public ChargeResult charge(UUID orderId, BigDecimal amount) {
        simulateTechnicalFailure("charge");
        if (amount.compareTo(declineAbove) > 0) {
            return new ChargeResult(false, null, "card declined");
        }
        return new ChargeResult(true, "PAY-" + orderId.toString().substring(0, 8), null);
    }

    public ChargeResult chargeFallback(UUID orderId, BigDecimal amount, Throwable cause) {
        log.warn("Charge for order {} unavailable after retries/circuit breaker: {}", orderId, cause.toString());
        return new ChargeResult(false, null, "payment gateway unavailable");
    }

    @Retry(name = "paymentGateway", fallbackMethod = "refundFallback")
    @CircuitBreaker(name = "paymentGateway")
    public String refund(UUID orderId) {
        simulateTechnicalFailure("refund");
        return "REF-" + orderId.toString().substring(0, 8);
    }

    /** A refund must not be dropped: rethrow so the Kafka listener retries and finally dead-letters the command. */
    public String refundFallback(UUID orderId, Throwable cause) {
        throw new GatewayUnavailableException("Refund for order " + orderId + " could not be processed", cause);
    }

    private void simulateTechnicalFailure(String operation) {
        if (failureRate > 0 && ThreadLocalRandom.current().nextDouble() < failureRate) {
            throw new GatewayUnavailableException("Simulated gateway failure during " + operation);
        }
    }
}
