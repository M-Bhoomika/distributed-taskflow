package com.taskflow.relay;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class JobEventRepository {

    private final JdbcTemplate jdbcTemplate;

    public JobEventRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void insertEvent(UUID jobId, String eventType) {
        jdbcTemplate.update(
                """
                INSERT INTO job_events (id, job_id, event_type, timestamp)
                VALUES (?::uuid, ?::uuid, ?, NOW())
                """,
                UUID.randomUUID().toString(),
                jobId.toString(),
                eventType);
    }
}
