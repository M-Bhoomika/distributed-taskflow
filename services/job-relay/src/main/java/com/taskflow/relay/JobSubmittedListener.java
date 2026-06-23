package com.taskflow.relay;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class JobSubmittedListener {

    private static final Logger log = LoggerFactory.getLogger(JobSubmittedListener.class);

    private final JobRelayService jobRelayService;

    public JobSubmittedListener(JobRelayService jobRelayService) {
        this.jobRelayService = jobRelayService;
    }

    @KafkaListener(
            topics = "${taskflow.kafka.topic.jobs-submitted}",
            containerFactory = "kafkaListenerContainerFactory")
    public void onJobSubmitted(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        log.info(
                "Consumed jobs.submitted message: topic={}, partition={}, offset={}, key={}, payload={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value());

        try {
            jobRelayService.relaySubmittedJob(record.value());
            acknowledgment.acknowledge();
        } catch (Exception ex) {
            try {
                jobRelayService.handleFailure(record.value(), ex);
            } catch (Exception failureEx) {
                log.error(
                        "Failure handling also failed for offset={} partition={}",
                        record.offset(),
                        record.partition(),
                        failureEx);
            }
            acknowledgment.acknowledge();
        }
    }
}
