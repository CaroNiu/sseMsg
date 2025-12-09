package com.example.sse.web;

import com.example.sse.model.MessageRecord;
import com.example.sse.service.MessageService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Simple API to publish messages for testing.
 * POST /api/publish
 * body: { "targetType":"TARGETED"|"BROADCAST"|"TOPIC", "targetIds":"user1,user2", "topic":"t1", "payload":{...} }
 */
@RestController
@RequestMapping("/api")
public class PublishController {
    private final MessageService messageService;
    private final ObjectMapper objectMapper;

    public PublishController(MessageService messageService, ObjectMapper objectMapper) {
        this.messageService = messageService;
        this.objectMapper = objectMapper;
    }

    @PostMapping("/publish")
    public ResponseEntity<?> publish(@RequestBody Map<String, Object> body) throws Exception {
        String targetType = (String) body.getOrDefault("targetType", "BROADCAST");
        String targetIds = body.getOrDefault("targetIds", "").toString();
        String topic = body.getOrDefault("topic", "").toString();
        Object payload = body.get("payload");
        String payloadJson = objectMapper.writeValueAsString(payload == null ? Map.of() : payload);

        MessageRecord rec = new MessageRecord();
        rec.setTargetType(targetType);
        rec.setTargetIds(targetIds);
        rec.setTopic(topic);
        rec.setPayloadJson(payloadJson);
        MessageRecord saved = messageService.createAndPublish(rec);
        return ResponseEntity.ok(Map.of("id", saved.getId()));
    }
}
