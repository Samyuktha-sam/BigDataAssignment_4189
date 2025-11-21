package com.example.demo.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class DlqConsumer {
	private static final Logger log = LoggerFactory.getLogger(DlqConsumer.class);

	@KafkaListener(topics = "${app.topic.orders-dlq:orders.DLQ}", groupId = "dlq-logger")
	public void onDlq(ConsumerRecord<Object, Object> record) {
		log.warn("DLQ received: topic={} partition={} offset={} key={} value={} headers={}",
				record.topic(), record.partition(), record.offset(), record.key(), record.value(), record.headers());
	}
}


