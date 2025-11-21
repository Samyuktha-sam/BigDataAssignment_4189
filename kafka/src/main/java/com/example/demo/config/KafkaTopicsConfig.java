package com.example.demo.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration
public class KafkaTopicsConfig {

	@Value("${kafka.bootstrap-servers}")
	private String bootstrapServers;

	@Value("${app.topic.orders:orders}")
	private String ordersTopic;

	@Value("${app.topic.orders-dlq:orders.DLQ}")
	private String ordersDlqTopic;

	@Value("${app.topic.orders-avg:orders-avg}")
	private String ordersAvgTopic;

	@Bean
	public KafkaAdmin kafkaAdmin() {
		Map<String, Object> configs = new HashMap<>();
		configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		return new KafkaAdmin(configs);
	}

	@Bean
	public NewTopic ordersTopic() {
		return TopicBuilder.name(ordersTopic).partitions(3).replicas(1).build();
	}

	@Bean
	public NewTopic ordersDlqTopic() {
		return TopicBuilder.name(ordersDlqTopic).partitions(3).replicas(1).build();
	}

	@Bean
	public NewTopic ordersAvgTopic() {
		return TopicBuilder.name(ordersAvgTopic).partitions(1).replicas(1).build();
	}
}


