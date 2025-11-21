package com.example.demo.producer;

import java.util.List;
import java.util.Random;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.example.demo.avro.Order;

@Component
public class OrderProducer {

	private final KafkaTemplate<String, Order> kafkaTemplate;
	private final Random random = new Random();
	private final List<String> products = List.of("Item1", "Item2", "Item3", "Item4");

	@Value("${app.topic.orders:orders}")
	private String ordersTopic;

	public OrderProducer(KafkaTemplate<String, Order> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	@Scheduled(fixedRateString = "${app.producer.rate.ms:2000}")
	public void sendRandomOrder() {
		String orderId = UUID.randomUUID().toString();
		String product = products.get(random.nextInt(products.size()));
		float price = 10 + random.nextFloat(90); // 10..100
		Order order = new Order(orderId, product, price);
		kafkaTemplate.send(ordersTopic, orderId, order);
	}
}


