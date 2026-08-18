package com.Kafka.Order_Service.Producer;

	import org.springframework.kafka.core.KafkaTemplate;
	import org.springframework.stereotype.Service;

	import com.Kafka.Order_Service.Config.KafkaTopicConfig;
	import com.Kafka.Order_Service.Event.OrderEvent;

	@Service
	public class OrderProducer {

	    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

	    public OrderProducer(
	            KafkaTemplate<String, OrderEvent> kafkaTemplate) {
	        this.kafkaTemplate = kafkaTemplate;
	    }

	    public void sendOrder(OrderEvent orderEvent) {

	        kafkaTemplate.send(
	                KafkaTopicConfig.ORDER_TOPIC,
	                orderEvent
	        );

	        System.out.println(
	                "Order event sent to Kafka: " + orderEvent
	        );
	    }
	}


