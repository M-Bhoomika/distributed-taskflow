package com.taskflow.relay;

import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Component
public class RelayKafkaPublisher {

    private static final Logger log = LoggerFactory.getLogger(RelayKafkaPublisher.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String processingTopic;
    private final String failedTopic;
    private final long publishTimeoutMs;

    public RelayKafkaPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${taskflow.kafka.topic.jobs-processing}") String processingTopic,
            @Value("${taskflow.kafka.topic.jobs-failed}") String failedTopic,
            @Value("${taskflow.relay.publish-timeout-ms}") long publishTimeoutMs) {
        this.kafkaTemplate = kafkaTemplate;
        this.processingTopic = processingTopic;
        this.failedTopic = failedTopic;
        this.publishTimeoutMs = publishTimeoutMs;
    }

    public void publishProcessing(String jobId, String messageJson) {
        publish(processingTopic, jobId, messageJson);
        log.info("Published job to {} job_id={}", processingTopic, jobId);
    }

    public void publishFailed(String jobId, String failureJson) {
        publish(failedTopic, jobId, failureJson);
        log.info("Published failure to {} job_id={}", failedTopic, jobId);
    }

    private void publish(String topic, String key, String value) {
        try {
            SendResult<String, String> result =
                    kafkaTemplate.send(topic, key, value).get(publishTimeoutMs, TimeUnit.MILLISECONDS);
            log.debug(
                    "Kafka publish confirmed topic={} partition={} offset={}",
                    result.getRecordMetadata().topic(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (Exception ex) {
            throw new IllegalStateException("Kafka publish failed for topic=" + topic, ex);
        }
    }
}
