package com.taskflow.relay;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class JobRepository {

    private final JdbcTemplate jdbcTemplate;

    public JobRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean markRunning(UUID jobId, String workerId) {
        int updated =
                jdbcTemplate.update(
                        """
                        UPDATE jobs
                        SET status = 'RUNNING',
                            started_at = NOW(),
                            worker_id = ?,
                            updated_at = NOW()
                        WHERE id = ?::uuid AND status = 'PENDING'
                        """,
                        workerId,
                        jobId.toString());
        return updated == 1;
    }

    public void markFailed(UUID jobId, String errorMessage) {
        jdbcTemplate.update(
                """
                UPDATE jobs
                SET status = 'FAILED',
                    error_message = ?,
                    completed_at = NOW(),
                    updated_at = NOW()
                WHERE id = ?::uuid
                """,
                errorMessage,
                jobId.toString());
    }
}
