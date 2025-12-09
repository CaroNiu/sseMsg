package com.example.sse.web;

import com.example.sse.model.MessageRecord;
import com.example.sse.repo.MessageRecordRepository;
import com.example.sse.registry.RedisSessionRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.*;

/**
 * Connect, ACK, Heartbeat endpoints.
 */
@RestController
@RequestMapping("/sse")
public class SseController {
    private final Logger log = LoggerFactory.getLogger(SseController.class);
    private final RedisSessionRegistry registry;
    private final MessageRecordRepository repo;
    private final ObjectMapper objectMapper;

    public SseController(RedisSessionRegistry registry, MessageRecordRepository repo, ObjectMapper objectMapper) {
        this.registry = registry; this.repo = repo; this.objectMapper = objectMapper;
    }

    @GetMapping("/connect")
    public SseEmitter connect(@RequestParam("userId") String userId, @RequestParam(value = "topics", required = false) String topicsCsv) {
        String connectionId = UUID.randomUUID().toString();
        SseEmitter emitter = new SseEmitter(24 * 60 * 60 * 1000L);
        List<String> topics = topicsCsv == null ? Collections.emptyList()
                : Arrays.stream(topicsCsv.split(",")).map(String::trim).filter(s->!s.isEmpty()).toList();

        registry.registerSession(userId, connectionId, emitter, topics);

        emitter.onCompletion(() -> registry.removeSession(userId, connectionId, topics));
        emitter.onTimeout(() -> registry.removeSession(userId, connectionId, topics));
        emitter.onError((ex) -> registry.removeSession(userId, connectionId, topics));

        Map<String,Object> info = Map.of("connectionId", connectionId, "connectedAt", Instant.now().toString());
        try { emitter.send(SseEmitter.event().name("connected").data(objectMapper.writeValueAsString(info))); } catch (IOException ignored){}

        pushPendingForUser(userId, connectionId, emitter);
        return emitter;
    }

    private void pushPendingForUser(String userId, String connectionId, SseEmitter emitter) {
        List<MessageRecord> pendings = repo.findByStatusAndTargetIdsContaining("PENDING_OFFLINE", userId);
        for (MessageRecord m : pendings) {
            try {
                emitter.send(SseEmitter.event().name("message").data(m.getPayloadJson()));
                m.setStatus("SENT");
                m.setUpdatedAt(Instant.now());
                repo.save(m);
            } catch (IOException ex) {
                // skip
            }
        }
    }

    @PostMapping("/ack")
    public ResponseEntity<?> ack(@RequestParam("messageId") Long messageId, @RequestParam("connectionId") String connectionId) {
        Optional<MessageRecord> opt = repo.findById(messageId);
        if (opt.isEmpty()) return ResponseEntity.notFound().build();
        MessageRecord m = opt.get();
        m.setStatus("ACKED");
        m.setUpdatedAt(Instant.now());
        repo.save(m);
        return ResponseEntity.ok(Map.of("messageId", messageId, "status", "ACKED"));
    }

    @PostMapping("/heartbeat")
    public ResponseEntity<?> heartbeat(@RequestParam("userId") String userId, @RequestParam("connectionId") String connectionId) {
        registry.refreshSessionTtl(userKey(userId), connectionId);
        return ResponseEntity.ok().build();
    }

    private String userKey(String userId) { return userId; }
}
