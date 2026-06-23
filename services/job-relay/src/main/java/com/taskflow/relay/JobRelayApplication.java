package com.taskflow.relay;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.transaction.annotation.EnableTransactionManagement;

@SpringBootApplication
@EnableTransactionManagement
public class JobRelayApplication {

    public static void main(String[] args) {
        SpringApplication.run(JobRelayApplication.class, args);
    }
}
