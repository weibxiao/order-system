package com.example.ordering.common.outbox;

import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** One-shot startup command enabled only when an event id is explicitly provided. */
@Component
@ConditionalOnProperty(name = "outbox.replay.event-id")
public class OutboxReplayCommand implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(OutboxReplayCommand.class);

    private final OutboxReplayService replayService;
    private final String eventId;
    private final String requestedBy;

    public OutboxReplayCommand(OutboxReplayService replayService,
                               @Value("${outbox.replay.event-id}") String eventId,
                               @Value("${outbox.replay.requested-by}") String requestedBy) {
        this.replayService = replayService;
        this.eventId = eventId;
        this.requestedBy = requestedBy;
    }

    @Override
    public void run(ApplicationArguments args) {
        UUID id = UUID.fromString(eventId);
        replayService.replay(id, requestedBy);
        log.warn("Operator {} re-queued failed outbox event {}", requestedBy, id);
    }
}
