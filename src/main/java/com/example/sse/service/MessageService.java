package com.example.sse.service;

import com.example.sse.model.MessageRecord;
import com.example.sse.repo.MessageRecordRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class MessageService {
    private final MessageRecordRepository repo;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;

    public MessageService(MessageRecordRepository repo, RabbitTemplate rabbitTemplate, ObjectMapper objectMapper) {
        this.repo = repo;
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * Persist message (outbox) and publish messageId to MQ for processing by consumers
     */
    @Transactional
    public MessageRecord createAndPublish(MessageRecord record) {
        record.setStatus("PENDING");
        record.setDeliveryAttempts(0);
        MessageRecord saved = repo.save(record);
        // publish message id to queue
        rabbitTemplate.convertAndSend("sse.outbound", String.valueOf(saved.getId()));
        return saved;
    }
}
