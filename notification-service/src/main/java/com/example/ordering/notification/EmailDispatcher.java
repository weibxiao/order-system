package com.example.ordering.notification;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Wraps the mail transport with Retry(CircuitBreaker(send)). When the SMTP server stays down the fallback throws, so
 * the Kafka listener's own back-off retries kick in and, if the outage lasts, the command lands in the dead-letter topic
 * instead of being silently lost.
 */
@Component
public class EmailDispatcher {

    private static final Logger log = LoggerFactory.getLogger(EmailDispatcher.class);

    private final EmailSender sender;

    public EmailDispatcher(EmailSender sender) {
        this.sender = sender;
    }

    @Retry(name = "email", fallbackMethod = "sendFallback")
    @CircuitBreaker(name = "email")
    public void send(String to, String subject, String body) {
        sender.send(to, subject, body);
    }

    public void sendFallback(String to, String subject, String body, Throwable cause) {
        log.warn("Email to {} could not be sent: {}", to, cause.toString());
        throw new EmailDeliveryException("Email delivery failed for " + to, cause);
    }
}
