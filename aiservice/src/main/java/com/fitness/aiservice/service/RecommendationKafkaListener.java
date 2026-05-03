package com.fitness.aiservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@AllArgsConstructor
@Slf4j
@Component
public class RecommendationKafkaListener {
    private final ActivityAiService activityAiService;

	@KafkaListener(topics = "ai-recommendations",groupId = "default")
	public void onMessage(ConsumerRecord<String, String> consumerRecord) throws JsonProcessingException {
		log.info("Consumed Message : {}", consumerRecord.value());
		activityAiService.processActivityMessage(consumerRecord.value());
	}

}
