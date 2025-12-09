package com.example.sse;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class SsePushReliableApplication {
    public static void main(String[] args) {
        SpringApplication.run(SsePushReliableApplication.class, args);
    }
}
