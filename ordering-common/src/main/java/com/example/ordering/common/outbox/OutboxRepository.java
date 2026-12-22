package com.example.ordering.common.outbox;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import jakarta.persistence.LockModeType;

public interface OutboxRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Locks a batch of due events. SKIP LOCKED lets several instances of the same service run the relay
     * concurrently without publishing the same row twice. Must run inside a transaction.
     */
    @Query(value = """
            SELECT * FROM outbox_event
            WHERE status = 'NEW' AND next_attempt_at <= :now
            ORDER BY created_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockNextBatch(@Param("now") Instant now, @Param("limit") int limit);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select event from OutboxEvent event where event.id = :id")
    Optional<OutboxEvent> findByIdForUpdate(@Param("id") UUID id);

    long countByStatus(OutboxEvent.Status status);

    long deleteByStatusAndSentAtBefore(OutboxEvent.Status status, Instant cutoff);
}
