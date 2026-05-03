package com.fitness.activityservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fitness.activityservice.model.Activity;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

@Component
@RequiredArgsConstructor
@Slf4j
public class AIRecommendationsProducer {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public void sendActivityToAiRecommendation(Activity activity) throws JsonProcessingException {
        log.info("Publishing to kafka topic");
        String value = objectMapper.writeValueAsString(activity);
        System.out.println(value);

        ProducerRecord<String, String> producerRecord =
                new ProducerRecord<>("ai-recommendations", value);

        CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(producerRecord);

        future.whenComplete((sendResult, throwable) -> {
            if (throwable != null) {
                handleFailure(null, value, throwable);
            } else {
                handleSuccess(null, value, sendResult);
            }
        });
    }

    private void handleFailure(String key, String val, Throwable throwable) {
        log.info("Failure");
    }

    private void handleSuccess(String key, String val, SendResult<String, String> sendResult) {
       log.info("Success");
       log.info("Key {}, Value: {}, Partition: {}",

                key,
                val,
                sendResult.getRecordMetadata().partition());

    }

}
