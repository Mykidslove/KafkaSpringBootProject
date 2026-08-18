package com.Kafka.Order_Service.Config;

	import org.apache.kafka.clients.admin.NewTopic;
	import org.springframework.context.annotation.Bean;
	import org.springframework.context.annotation.Configuration;

	@Configuration
	public class KafkaTopicConfig {

	    public static final String ORDER_TOPIC = "order-created-v3";

	    @Bean
	    public NewTopic orderTopic() {

	        return new NewTopic(
	                ORDER_TOPIC,
	                1,
	                (short) 1);

	    }

	}


