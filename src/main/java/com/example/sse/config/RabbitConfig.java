package com.example.sse.config;

import org.springframework.amqp.core.Queue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitConfig {
    @Value("${app.rabbit.queue:sse.outbound}")
    private String queueName;

    @Bean
    public Queue outboundQueue() {
        return new Queue(queueName, true);
    }
}
