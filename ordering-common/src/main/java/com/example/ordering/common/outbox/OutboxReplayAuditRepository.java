package com.example.ordering.common.outbox;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxReplayAuditRepository extends JpaRepository<OutboxReplayAudit, UUID> {}
