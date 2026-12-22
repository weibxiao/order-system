package com.example.ordering.payment;

/** Technical failure talking to the payment gateway (timeouts, 5xx...). Retried and counted by the circuit breaker. */
public class GatewayUnavailableException extends RuntimeException {
    public GatewayUnavailableException(String message) { super(message); }
    public GatewayUnavailableException(String message, Throwable cause) { super(message, cause); }
}
