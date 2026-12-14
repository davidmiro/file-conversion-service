package dev.david.file_conversion_service.service;

import dev.david.file_conversion_service.dto.OutboxStatus;
import dev.david.file_conversion_service.model.OutboxEvent;
import dev.david.file_conversion_service.repository.OutboxEventRepository;
import dev.david.file_conversion_service.scheduler.OutboxScheduler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class OutboxSchedulerTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @InjectMocks
    private OutboxScheduler outboxScheduler;

    @Test
    void publishOutboxEvents_shouldSendToKafkaAndMarkAsSent_whenPendingEventsExist() {

        OutboxEvent event = new OutboxEvent(
                "file.conversion.completed", "key-1",
                "{}", OutboxStatus.PENDING, Instant.now());

        when(outboxEventRepository.findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        outboxScheduler.processOutboxMessages();

        verify(kafkaTemplate).send(event.getTopic(), event.getKey(), event.getPayload());
        assertEquals(OutboxStatus.SENT, event.getStatus());
        verify(outboxEventRepository).save(event);
    }

    @Test
    void processOutboxMessages_shouldKeepPendingStatus_whenKafkaSendFails() {

        OutboxEvent event = new OutboxEvent(
                "file.conversion.completed", "key-1",
                "{}", OutboxStatus.PENDING, Instant.now());

        when(outboxEventRepository.findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Kafka error")));

        outboxScheduler.processOutboxMessages();

        verify(outboxEventRepository, never()).save(any());
    }
}