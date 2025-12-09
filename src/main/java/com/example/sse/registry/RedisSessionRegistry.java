package com.example.sse.registry;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.*;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Component
public class RedisSessionRegistry {
    private final Logger log = LoggerFactory.getLogger(RedisSessionRegistry.class);
    private final StringRedisTemplate redisTemplate;
    private final String instanceId = UUID.randomUUID().toString();
    private final Map<String, SseEmitter> localEmitters = new ConcurrentHashMap<>();
    private final long sessionTtlSeconds;

    public RedisSessionRegistry(StringRedisTemplate redisTemplate, org.springframework.core.env.Environment env) {
        this.redisTemplate = redisTemplate;
        this.sessionTtlSeconds = Long.parseLong(env.getProperty("app.sse.session-ttl-seconds", "300"));
        log.info("InstanceId={}", instanceId);
    }

    @PostConstruct
    public void init() {
        redisTemplate.opsForSet().add("sse:instances", instanceId);
        redisTemplate.expire("sse:instances", Duration.ofSeconds(sessionTtlSeconds * 6));
    }

    public String getInstanceId() { return instanceId; }

    public void registerSession(String userId, String connectionId, SseEmitter emitter, List<String> topics) {
        localEmitters.put(connectionId, emitter);
        String userKey = userKey(userId);
        String instKey = instanceKey(instanceId);
        String memberForUser = instanceId + "|" + connectionId;
        String memberForInst = userId + "|" + connectionId;

        redisTemplate.opsForSet().add(userKey, memberForUser);
        redisTemplate.opsForSet().add(instKey, memberForInst);

        for (String topic : topics) {
            String topicKey = topicKey(topic);
            redisTemplate.opsForSet().add(topicKey, memberForUser);
            redisTemplate.expire(topicKey, Duration.ofSeconds(sessionTtlSeconds));
        }

        redisTemplate.expire(userKey, Duration.ofSeconds(sessionTtlSeconds));
        redisTemplate.expire(instKey, Duration.ofSeconds(sessionTtlSeconds));

        log.info("registerSession user={} conn={} topics={}", userId, connectionId, topics);
    }

    public void removeSession(String userId, String connectionId, List<String> topics) {
        localEmitters.remove(connectionId);
        String userKey = userKey(userId);
        String instKey = instanceKey(instanceId);
        String memberForUser = instanceId + "|" + connectionId;
        String memberForInst = userId + "|" + connectionId;

        redisTemplate.opsForSet().remove(userKey, memberForUser);
        redisTemplate.opsForSet().remove(instKey, memberForInst);

        for (String topic : topics) {
            redisTemplate.opsForSet().remove(topicKey(topic), memberForUser);
        }

        log.info("removeSession user={} conn={}", userId, connectionId);
    }

    public void refreshSessionTtl(String userId, String connectionId) {
        redisTemplate.expire(userKey(userId), Duration.ofSeconds(sessionTtlSeconds));
        redisTemplate.expire(instanceKey(instanceId), Duration.ofSeconds(sessionTtlSeconds));
    }

    public Optional<SseEmitter> getLocalEmitter(String connectionId) {
        return Optional.ofNullable(localEmitters.get(connectionId));
    }

    public Set<String> getAllInstances() {
        Set<String> s = redisTemplate.opsForSet().members("sse:instances");
        return s == null ? Collections.emptySet() : s;
    }

    public Set<String> getTopicMembers(String topic) {
        Set<String> s = redisTemplate.opsForSet().members(topicKey(topic));
        return s == null ? Collections.emptySet() : s;
    }

    // Bulk fetch sessions for many users using pipeline to reduce RTT
    public Map<String, List<SessionEntry>> getSessionsForUsersBulk(List<String> userIds) {
        if (userIds == null || userIds.isEmpty()) return Collections.emptyMap();
        List<String> keys = userIds.stream().map(this::userKey).collect(Collectors.toList());
        List<Object> results = redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            for (String k : keys) {
                connection.keyCommands().sMembers(redisTemplate.getStringRedisSerializer().serialize(k));
            }
            return null;
        });
        Map<String, List<SessionEntry>> out = new HashMap<>();
        for (int i = 0; i < keys.size(); i++) {
            Object o = results.get(i);
            List<String> members = (o instanceof List) ? ((List<?>) o).stream().map(Object::toString).collect(Collectors.toList()) : Collections.emptyList();
            List<SessionEntry> entries = members.stream().map(s -> {
                String[] parts = s.split("\\|", 2);
                if (parts.length == 2) return new SessionEntry(parts[0], parts[1]);
                return null;
            }).filter(Objects::nonNull).collect(Collectors.toList());
            out.put(userIds.get(i), entries);
        }
        return out;
    }

    private String userKey(String userId) { return "sse:user:" + userId; }
    private String instanceKey(String inst) { return "sse:instance:" + inst; }
    private String topicKey(String topic) { return "sse:topic:" + topic; }

    public static class SessionEntry {
        private final String instanceId;
        private final String connectionId;
        public SessionEntry(String instanceId, String connectionId) {
            this.instanceId = instanceId; this.connectionId = connectionId;
        }
        public String getInstanceId() { return instanceId; }
        public String getConnectionId() { return connectionId; }
    }
}
