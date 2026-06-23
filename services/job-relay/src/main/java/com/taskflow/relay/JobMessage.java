package com.taskflow.relay;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

public record JobMessage(
        @JsonProperty("job_id") String jobId,
        @JsonProperty("job_type") String jobType,
        @JsonProperty("payload") Map<String, Object> payload) {}
