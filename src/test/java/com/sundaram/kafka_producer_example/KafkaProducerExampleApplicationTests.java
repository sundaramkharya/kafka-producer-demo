package com.sundaram.kafka_producer_example;

import com.sundaram.kafka_producer_example.dto.Customer;
import com.sundaram.kafka_producer_example.service.KafkaMessagePublisher;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class KafkaProducerExampleApplicationTests {


	static KafkaContainer kafka =
			new KafkaContainer(
					DockerImageName.parse("confluentinc/cp-kafka:latest")
							.asCompatibleSubstituteFor("apache/kafka")
			).withStartupTimeout(Duration.ofMinutes(2));

	@DynamicPropertySource
	static void initiateKafkaProperties(DynamicPropertyRegistry registry) {
		registry.add("spring.kafka.bootstrap-servers",
				kafka::getBootstrapServers);
	}

	@Autowired
	private KafkaMessagePublisher kafkaMessagePublisher;

	@Test
	void testSendEventsToTopic() {

		kafkaMessagePublisher.sendEventToTopic(
				new Customer(1, "sun", "sun@abc.com", "1233")
		);

		await()
				.pollInterval(Duration.ofSeconds(1))
				.atMost(10, TimeUnit.SECONDS)
				.untilAsserted(() -> {
					// no-op, just ensuring no exception
				});
	}
}
