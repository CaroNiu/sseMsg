package com.example.sse.pubsub;

import com.example.sse.registry.RedisSessionRegistry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;

/**
 * 每个实例订阅 sse:push:instance:{instanceId}
 */
@Component
public class InstanceRedisSubscriber implements MessageListener {
    private final Logger log = LoggerFactory.getLogger(InstanceRedisSubscriber.class);
    private final RedisSessionRegistry registry;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public InstanceRedisSubscriber(RedisSessionRegistry registry, StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.registry = registry; this.redisTemplate = redisTemplate; this.objectMapper = objectMapper;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void subscribe() {
        String ch = "sse:push:instance:" + registry.getInstanceId();
        log.info("Subscribing to {}", ch);
        redisTemplate.getConnectionFactory().getConnection().subscribe(this, ch.getBytes());
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String raw = new String(message.getBody());
        try {
            JsonNode root = objectMapper.readTree(raw);
            if (root.has("type") && "instancePush".equals(root.get("type").asText())) {
                if (root.has("pushes") && root.get("pushes").isArray()) {
                    for (JsonNode p : root.get("pushes")) {
                        String connectionId = p.get("connectionId").asText();
                        String payloadJson = p.get("payload").asText();
                        registry.getLocalEmitter(connectionId).ifPresent(emitter -> {
                            try {
                                emitter.send(SseEmitter.event().name("message").data(payloadJson));
                            } catch (IOException ex) {
                                log.warn("failed send to connection {}, removing", connectionId);
                                emitter.complete();
                            }
                        });
                    }
                } else if (root.has("payload")) {
                    String payloadJson = root.get("payload").asText();
                    // broadcast to all local emitters
                    // For demo we skip optimized local broadcast method
                }
            }
        } catch (Exception ex) {
            log.error("Error processing pubsub message", ex);
        }
    }
}
