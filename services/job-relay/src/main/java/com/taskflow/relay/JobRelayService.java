package com.taskflow.relay;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class JobRelayService {

    private static final Logger log = LoggerFactory.getLogger(JobRelayService.class);

    private final ObjectMapper objectMapper;
    private final JobRepository jobRepository;
    private final JobEventRepository jobEventRepository;
    private final RelayKafkaPublisher relayKafkaPublisher;
    private final String workerId;

    public JobRelayService(
            ObjectMapper objectMapper,
            JobRepository jobRepository,
            JobEventRepository jobEventRepository,
            RelayKafkaPublisher relayKafkaPublisher,
            @Value("${taskflow.worker-id}") String workerId) {
        this.objectMapper = objectMapper;
        this.jobRepository = jobRepository;
        this.jobEventRepository = jobEventRepository;
        this.relayKafkaPublisher = relayKafkaPublisher;
        this.workerId = workerId;
    }

    @Transactional
    public void relaySubmittedJob(String rawMessage) {
        JobMessage message = parseMessage(rawMessage);
        UUID jobId = UUID.fromString(message.jobId());

        log.info(
                "Relaying jobs.submitted job_id={} job_type={} worker_id={}",
                jobId,
                message.jobType(),
                workerId);

        boolean updated = jobRepository.markRunning(jobId, workerId);
        if (!updated) {
            log.warn("Skipping relay; job_id={} is not in PENDING status", jobId);
            return;
        }

        jobEventRepository.insertEvent(jobId, "JOB_STARTED");
        relayKafkaPublisher.publishProcessing(jobId.toString(), rawMessage);

        log.info("Relay complete job_id={} status=RUNNING event=JOB_STARTED", jobId);
    }

    public void handleFailure(String rawMessage, Exception cause) {
        String errorMessage = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
        log.error("Relay failed for message={}", rawMessage, cause);

        try {
            JobMessage message = parseMessage(rawMessage);
            UUID jobId = UUID.fromString(message.jobId());
            jobRepository.markFailed(jobId, errorMessage);
            jobEventRepository.insertEvent(jobId, "JOB_FAILED");
            relayKafkaPublisher.publishFailed(jobId.toString(), buildFailurePayload(message, errorMessage));
        } catch (Exception ex) {
            log.error("Could not record failure metadata for message={}", rawMessage, ex);
        }
    }

    private JobMessage parseMessage(String rawMessage) {
        try {
            return objectMapper.readValue(rawMessage, JobMessage.class);
        } catch (Exception ex) {
            throw new IllegalArgumentException("Invalid job message JSON", ex);
        }
    }

    private String buildFailurePayload(JobMessage message, String errorMessage) {
        try {
            Map<String, Object> failure = new LinkedHashMap<>();
            failure.put("job_id", message.jobId());
            failure.put("job_type", message.jobType());
            failure.put("payload", message.payload());
            failure.put("error_message", errorMessage);
            return objectMapper.writeValueAsString(failure);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to serialize failure payload", ex);
        }
    }
}
