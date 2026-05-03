package com.fitness.activityservice.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@Slf4j
public class KafkaConfig {
    @Bean
	public NewTopic aiRecommendations() {
		return TopicBuilder.name("ai-recommendations").partitions(3).replicas(3).build();
	}

}
