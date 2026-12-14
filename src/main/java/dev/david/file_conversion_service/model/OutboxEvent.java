package dev.david.file_conversion_service.model;

import dev.david.file_conversion_service.dto.OutboxStatus;
import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "outbox_events")
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    private String topic;

    @Column(name = "message_key")
    private String key;

    @Column(columnDefinition = "TEXT")
    private String payload;

    @Enumerated(EnumType.STRING)
    private OutboxStatus status;
    private Instant createdAt;

    public OutboxEvent(String topic, String key, String payload, OutboxStatus status, Instant createdAt) {
        this.topic = topic;
        this.key = key;
        this.payload = payload;
        this.status = status;
        this.createdAt = createdAt;
    }
}