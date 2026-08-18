package com.Kafka.Order_Service.Controller;

import com.Kafka.Order_Service.Event.OrderEvent;
	import com.Kafka.Order_Service.Producer.OrderProducer;
	import org.springframework.http.ResponseEntity;
	import org.springframework.web.bind.annotation.*;

	@RestController
	@RequestMapping("/api/orders")
	public class OrderController {

	    private final OrderProducer orderProducer;

	    public OrderController(OrderProducer orderProducer) {
	        this.orderProducer = orderProducer;
	    }

	    @PostMapping
	    public ResponseEntity<String> createOrder(
	            @RequestBody OrderEvent orderEvent) {

	        orderProducer.sendOrder(orderEvent);

	        return ResponseEntity.ok(
	                "Order event published successfully"
	        );
	    }
	}