package com.example.ordering.notification;

/** Transport abstraction: log-only for development, SMTP for real delivery. */
public interface EmailSender {
    void send(String to, String subject, String body);
}
