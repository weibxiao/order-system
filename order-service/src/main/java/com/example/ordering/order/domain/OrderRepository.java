package com.example.ordering.order.domain;

import java.util.UUID;
import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OrderRepository extends JpaRepository<Order, UUID> {

    @Query(value = """
            SELECT * FROM customer_order
            WHERE status IN (:statuses) AND updated_at < :cutoff
            ORDER BY updated_at
            LIMIT :limitValue
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Order> lockStaleOrders(@Param("statuses") List<OrderStatus> statuses,
                                @Param("cutoff") Instant cutoff, @Param("limitValue") int limit);
}
