package com.example.sse.queue;

import com.example.sse.model.MessageRecord;
import com.example.sse.repo.MessageRecordRepository;
import com.example.sse.registry.RedisSessionRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.transaction.Transactional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Consumer reads messageId (String) from RabbitMQ, loads DB record and routes.
 */
@Component
public class QueueConsumer {
    private final Logger log = LoggerFactory.getLogger(QueueConsumer.class);
    private final MessageRecordRepository repo;
    private final RedisSessionRegistry registry;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public QueueConsumer(MessageRecordRepository repo, RedisSessionRegistry registry,
                         StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.repo = repo;
        this.registry = registry;
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    @RabbitListener(queues = "${app.rabbit.queue:sse.outbound}")
    @Transactional
    public void onMessage(String messageIdStr) {
        Long id;
        try { id = Long.valueOf(messageIdStr); } catch (Exception e) { log.warn("Invalid id: {}", messageIdStr); return; }
        MessageRecord rec = repo.findByIdForUpdate(id);
        if (rec == null) {
            log.warn("MessageRecord {} not found", id);
            return;
        }

        try {
            rec.setDeliveryAttempts(rec.getDeliveryAttempts() + 1);
            rec.setLastAttemptAt(Instant.now());

            if ("BROADCAST".equalsIgnoreCase(rec.getTargetType())) {
                Set<String> instances = registry.getAllInstances();
                String raw = buildInstanceEnvelope(rec.getId(), rec.getPayloadJson(), null);
                for (String inst : instances) {
                    String channel = "sse:push:instance:" + inst;
                    redisTemplate.convertAndSend(channel, raw);
                }
                rec.setStatus("SENT");
            } else if ("TOPIC".equalsIgnoreCase(rec.getTargetType())) {
                Set<String> topicMembers = registry.getTopicMembers(rec.getTopic());
                if (topicMembers.isEmpty()) {
                    rec.setStatus("PENDING_OFFLINE");
                } else {
                    pushToMembers(topicMembers, rec);
                    rec.setStatus("SENT");
                }
            } else if ("TARGETED".equalsIgnoreCase(rec.getTargetType())) {
                List<String> userIds = Arrays.stream(Optional.ofNullable(rec.getTargetIds()).orElse("").split(","))
                        .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toList());
                if (userIds.isEmpty()) {
                    rec.setStatus("FAILED");
                    rec.setFailureReason("no target user ids");
                } else {
                    Map<String, List<RedisSessionRegistry.SessionEntry>> sessionsByUser = registry.getSessionsForUsersBulk(userIds);
                    Map<String, List<RedisSessionRegistry.SessionEntry>> byInstance = new HashMap<>();
                    for (List<RedisSessionRegistry.SessionEntry> entries : sessionsByUser.values()) {
                        for (RedisSessionRegistry.SessionEntry e : entries) {
                            byInstance.computeIfAbsent(e.getInstanceId(), k -> new ArrayList<>()).add(e);
                        }
                    }
                    if (byInstance.isEmpty()) {
                        rec.setStatus("PENDING_OFFLINE");
                    } else {
                        String payloadJson = rec.getPayloadJson();
                        for (Map.Entry<String, List<RedisSessionRegistry.SessionEntry>> e : byInstance.entrySet()) {
                            String inst = e.getKey();
                            List<Map<String,Object>> pushes = e.getValue().stream().map(s -> {
                                Map<String,Object> m = new HashMap<>();
                                m.put("connectionId", s.getConnectionId());
                                m.put("payload", payloadJson);
                                return m;
                            }).collect(Collectors.toList());
                            Map<String,Object> envelope = new HashMap<>();
                            envelope.put("type", "instancePush");
                            envelope.put("messageId", rec.getId());
                            envelope.put("pushes", pushes);
                            String json = objectMapper.writeValueAsString(envelope);
                            redisTemplate.convertAndSend("sse:push:instance:" + inst, json);
                        }
                        rec.setStatus("SENT");
                    }
                }
            } else {
                rec.setStatus("FAILED");
                rec.setFailureReason("unknown targetType:" + rec.getTargetType());
            }

            rec.setUpdatedAt(Instant.now());
            repo.save(rec);
        } catch (Exception ex) {
            log.error("Error delivering message {}", id, ex);
            rec.setStatus("PENDING_OFFLINE");
            rec.setFailureReason(ex.getMessage());
            rec.setUpdatedAt(Instant.now());
            repo.save(rec);
        }
    }

    private String buildInstanceEnvelope(Long messageId, String payloadJson, List<String> connectionIds) throws Exception {
        Map<String,Object> envelope = new HashMap<>();
        envelope.put("type", "instancePush");
        envelope.put("messageId", messageId);
        if (connectionIds != null) {
            List<Map<String,Object>> pushes = new ArrayList<>();
            for (String cid : connectionIds) {
                Map<String,Object> p = new HashMap<>();
                p.put("connectionId", cid);
                p.put("payload", payloadJson);
                pushes.add(p);
            }
            envelope.put("pushes", pushes);
        } else {
            envelope.put("payload", payloadJson);
        }
        return objectMapper.writeValueAsString(envelope);
    }

    private void pushToMembers(Set<String> members, MessageRecord rec) throws Exception {
        Map<String, List<Map<String,Object>>> byInstance = new HashMap<>();
        for (String m : members) {
            String[] parts = m.split("\\|", 2);
            if (parts.length != 2) continue;
            String inst = parts[0];
            String conn = parts[1];
            byInstance.computeIfAbsent(inst, k -> new ArrayList<>()).add(Map.of("connectionId", conn, "payload", rec.getPayloadJson()));
        }
        for (Map.Entry<String, List<Map<String,Object>>> e : byInstance.entrySet()) {
            Map<String,Object> envelope = new HashMap<>();
            envelope.put("type", "instancePush");
            envelope.put("messageId", rec.getId());
            envelope.put("pushes", e.getValue());
            String json = objectMapper.writeValueAsString(envelope);
            redisTemplate.convertAndSend("sse:push:instance:" + e.getKey(), json);
        }
    }
}
