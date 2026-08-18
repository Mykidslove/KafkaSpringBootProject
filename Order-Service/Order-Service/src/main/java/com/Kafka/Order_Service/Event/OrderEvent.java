package com.Kafka.Order_Service.Event;


import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class OrderEvent {

    private Long orderId;

    private String productName;

    private Integer quantity;

    private Double price;

    private String customerName;

}