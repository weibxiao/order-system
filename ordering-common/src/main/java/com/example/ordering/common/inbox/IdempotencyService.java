package com.example.ordering.common.inbox;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent-consumer guard (inbox). Recording the message id happens in the same transaction as the business
 * change, so "processed" and "effects applied" are atomic. A concurrent duplicate hits the primary key,
 * the transaction rolls back and the redelivery is then recognised as a duplicate.
 */
@Service
public class IdempotencyService {

    private final ProcessedMessageRepository repository;

    public IdempotencyService(ProcessedMessageRepository repository) {
        this.repository = repository;
    }

    /** @return true if this is the first time the message is seen and should be processed. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean firstTime(String messageId) {
        if (repository.existsById(messageId)) {
            return false;
        }
        repository.saveAndFlush(new ProcessedMessage(messageId));
        return true;
    }
}
