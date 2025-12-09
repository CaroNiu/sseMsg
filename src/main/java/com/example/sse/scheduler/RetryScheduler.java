package com.example.sse.scheduler;

import com.example.sse.model.MessageRecord;
import com.example.sse.repo.MessageRecordRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

@Component
public class RetryScheduler {
    private final Logger log = LoggerFactory.getLogger(RetryScheduler.class);
    private final MessageRecordRepository repo;
    private final RabbitTemplate rabbitTemplate;
    private final int maxAttempts;

    public RetryScheduler(MessageRecordRepository repo, RabbitTemplate rabbitTemplate, org.springframework.core.env.Environment env) {
        this.repo = repo;
        this.rabbitTemplate = rabbitTemplate;
        this.maxAttempts = Integer.parseInt(env.getProperty("app.sse.max-delivery-attempts", "5"));
    }

    // every configured seconds look for pending messages and requeue
    @Scheduled(fixedDelayString = "${app.sse.retry-interval-seconds:30}000")
    public void retryPending() {
        List<MessageRecord> list = repo.findByStatusAndDeliveryAttemptsLessThanOrderByCreatedAtAsc("PENDING_OFFLINE", maxAttempts);
        for (MessageRecord m : list) {
            try {
                m.setStatus("PENDING");
                m.setUpdatedAt(Instant.now());
                repo.save(m);
                rabbitTemplate.convertAndSend("sse.outbound", String.valueOf(m.getId()));
                log.info("Requeued message {}", m.getId());
            } catch (Exception ex) {
                log.error("Failed requeue {}", m.getId(), ex);
            }
        }
    }
}
