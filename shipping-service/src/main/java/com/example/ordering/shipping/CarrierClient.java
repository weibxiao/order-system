package com.example.ordering.shipping;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Client for the (simulated) carrier API; protected by Retry(CircuitBreaker(call)) like the payment gateway. */
@Component
public class CarrierClient {

    private static final Logger log = LoggerFactory.getLogger(CarrierClient.class);

    public record BookingResult(boolean booked, String trackingNumber, String reason) {}

    private final double failureRate;

    public CarrierClient(@Value("${shipping.carrier.failure-rate:0.0}") double failureRate) {
        this.failureRate = failureRate;
    }

    @Retry(name = "carrier", fallbackMethod = "bookFallback")
    @CircuitBreaker(name = "carrier")
    public BookingResult book(UUID orderId, String address) {
        if (failureRate > 0 && ThreadLocalRandom.current().nextDouble() < failureRate) {
            throw new CarrierUnavailableException("Simulated carrier failure");
        }
        if (address == null || address.isBlank() || address.toUpperCase().contains("INVALID")) {
            return new BookingResult(false, null, "address not deliverable");
        }
        return new BookingResult(true, "TRK-" + orderId.toString().substring(0, 8).toUpperCase(), null);
    }

    public BookingResult bookFallback(UUID orderId, String address, Throwable cause) {
        log.warn("Carrier unavailable for order {}: {}", orderId, cause.toString());
        return new BookingResult(false, null, "carrier unavailable");
    }
}
