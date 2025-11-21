package com.example.demo.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;

import com.example.demo.avro.Order;
import com.example.demo.avro.OrderAverage;

import io.confluent.kafka.serializers.AbstractKafkaAvroSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.springframework.util.backoff.ExponentialBackOff;

@EnableKafka
@Configuration
public class KafkaAvroConfig {

	@Value("${kafka.bootstrap-servers}")
	private String bootstrapServers;

	@Value("${schema.registry.url}")
	private String schemaRegistryUrl;

	@Value("${app.topic.orders-dlq:orders.DLQ}")
	private String ordersDlqTopic;

	private Map<String, Object> commonProducerProps() {
		Map<String, Object> props = new HashMap<>();
		props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
		props.put(AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
		props.put(ProducerConfig.ACKS_CONFIG, "all");
		props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
		return props;
	}

	@Bean
	public ProducerFactory<String, Order> orderProducerFactory() {
		return new DefaultKafkaProducerFactory<>(commonProducerProps());
	}

	@Bean
	public ProducerFactory<String, OrderAverage> orderAvgProducerFactory() {
		return new DefaultKafkaProducerFactory<>(commonProducerProps());
	}

	@Bean
	public KafkaTemplate<String, Order> orderKafkaTemplate() {
		return new KafkaTemplate<>(orderProducerFactory());
	}

	@Bean
	public KafkaTemplate<String, OrderAverage> orderAvgKafkaTemplate() {
		return new KafkaTemplate<>(orderAvgProducerFactory());
	}

	@Bean
	public KafkaTemplate<Object, Object> genericKafkaTemplate() {
		return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(commonProducerProps()));
	}

	private Map<String, Object> commonConsumerProps() {
		Map<String, Object> props = new HashMap<>();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		// Use ErrorHandlingDeserializer to handle deserialization problems cleanly
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
		props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, KafkaAvroDeserializer.class);
		props.put(AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
		props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		return props;
	}

	@Bean
	public ConsumerFactory<String, Order> orderConsumerFactory() {
		return new DefaultKafkaConsumerFactory<>(commonConsumerProps());
	}

	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, Order> kafkaListenerContainerFactory(
			ConsumerFactory<String, Order> orderConsumerFactory,
			CommonErrorHandler commonErrorHandler) {
		ConcurrentKafkaListenerContainerFactory<String, Order> factory =
				new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(orderConsumerFactory);
		factory.setCommonErrorHandler(commonErrorHandler);
		return factory;
	}

	@Bean
	public CommonErrorHandler commonErrorHandler(DeadLetterPublishingRecoverer recoverer) {
		ExponentialBackOff backOff = new ExponentialBackOff(500L, 2.0);
		backOff.setMaxElapsedTime(5_000L); // ~5 seconds total before DLQ
		return new DefaultErrorHandler(recoverer, backOff);
	}

	@Bean
	public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(KafkaTemplate<Object, Object> genericKafkaTemplate) {
		return new DeadLetterPublishingRecoverer((r, e) -> ordersDlqTopic, genericKafkaTemplate);
	}
}


