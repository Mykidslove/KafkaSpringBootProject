package com.kafka.notification_service.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.kafka.notification_service.event.OrderEvent;

@Service
public class NotificationConsumer {

    @KafkaListener(
            topics = "order-created-v3",
            groupId = "notification-group-newJson"
    )
    public void consumeOrderEvent(OrderEvent orderEvent) {

        System.out.println("========== NEW ORDER ==========");
        System.out.println("Order ID      : " + orderEvent.getOrderId());
        System.out.println("Product       : " + orderEvent.getProductName());
        System.out.println("Quantity      : " + orderEvent.getQuantity());
        System.out.println("Price         : " + orderEvent.getPrice());
        System.out.println("Customer Name : " + orderEvent.getCustomerName());
        System.out.println("===============================");
        System.out.println("Email notification sent successfully.");
    }
}