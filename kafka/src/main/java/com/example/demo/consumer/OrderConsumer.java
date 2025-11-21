package com.example.demo.consumer;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import com.example.demo.avro.Order;
import com.example.demo.avro.OrderAverage;
import org.springframework.kafka.support.KafkaHeaders;

@Component
public class OrderConsumer {
	private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

	private final KafkaTemplate<String, OrderAverage> orderAvgTemplate;
	private final Random random = new Random();
	private final AtomicLong count = new AtomicLong(0);
	private final AtomicReference<BigDecimal> sum = new AtomicReference<>(BigDecimal.ZERO);

	@Value("${app.topic.orders-avg:orders-avg}")
	private String ordersAvgTopic;

	public OrderConsumer(KafkaTemplate<String, OrderAverage> orderAvgTemplate) {
		this.orderAvgTemplate = orderAvgTemplate;
	}

	@KafkaListener(topics = "${app.topic.orders:orders}", groupId = "order-consumer", containerFactory = "kafkaListenerContainerFactory")
	public void onMessage(@Payload Order order,
						  @Header(KafkaHeaders.RECEIVED_KEY) String key,
						  ConsumerRecord<String, Order> record) {
		// Simulate transient failure ~10% to exercise retries/DLQ
		if (random.nextInt(10) == 0) {
			throw new RuntimeException("Simulated transient failure processing order " + order.getOrderId());
		}

		long newCount = count.incrementAndGet();
		sum.updateAndGet(prev -> prev.add(BigDecimal.valueOf(order.getPrice())));
		BigDecimal average = sum.get().divide(BigDecimal.valueOf(newCount), 2, RoundingMode.HALF_UP);

		log.info("Consumed order key={} product={} price={} | runningAvg={} over {} orders",
				key, order.getProduct(), order.getPrice(), average, newCount);

		OrderAverage avgRecord = new OrderAverage(newCount, average.floatValue());
		orderAvgTemplate.send(ordersAvgTopic, "avg", avgRecord);
	}
}


