package com.example.ordering.order;

import java.math.BigDecimal;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import com.example.ordering.order.domain.LineItem;
import com.example.ordering.order.domain.Order;
import com.example.ordering.order.saga.OrderService;

@SpringBootTest
public class OrderServiceTest {
	@Autowired
	private OrderService service;
	@Test
	public void createOrder() {
		 Order order = new Order("c1", "c1@example.com", "1 Main St", List.of(new LineItem("SKU-1", 2, new BigDecimal("10.00"))));
		 service.createOrder(order);
	}
}
