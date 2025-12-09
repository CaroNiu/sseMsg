package com.example.sse.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

@Entity
@Table(name = "message_records", indexes = {
        @Index(name = "idx_status", columnList = "status"),
        @Index(name = "idx_target_type", columnList = "targetType")
})
@Getter
@Setter
@NoArgsConstructor
public class MessageRecord {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Lob
    @Column(columnDefinition = "text")
    private String payloadJson;

    // BROADCAST, TARGETED, TOPIC
    private String targetType;

    // when TARGETED: comma-separated userIds; when TOPIC: empty
    @Column(length = 2000)
    private String targetIds;

    private String topic;

    private String status; // PENDING, SENT, ACKED, FAILED, PENDING_OFFLINE

    private int deliveryAttempts;

    private Instant lastAttemptAt;

    private Instant createdAt = Instant.now();

    private Instant updatedAt = Instant.now();

    private String failureReason;
}
