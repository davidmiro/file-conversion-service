package dev.david.file_conversion_service;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.david.file_conversion_service.dto.FileConversionRequestedEvent;
import dev.david.file_conversion_service.dto.OutboxStatus;
import dev.david.file_conversion_service.model.OutboxEvent;
import dev.david.file_conversion_service.repository.InboxEventRepository;
import dev.david.file_conversion_service.repository.OutboxEventRepository;
import dev.david.file_conversion_service.service.MinioStorageService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.io.ByteArrayInputStream;
import java.util.List;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import java.time.Duration;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

@SpringBootTest
@ActiveProfiles("dev")
@EmbeddedKafka(
        partitions = 1,
        topics = {"file.conversion.requested", "file.conversion.completed"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
@TestPropertySource(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
public class FileConversionIntegrationTest {

    @MockitoBean
    private MinioStorageService minioStorageService;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private InboxEventRepository inboxEventRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @BeforeEach
    void cleanDatabase() {
        outboxEventRepository.deleteAll();
        inboxEventRepository.deleteAll();
    }

    @Test
    void shouldProcessConversionEndToEndAndIgnoreDuplicateEvents () throws Exception {

        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "uploads/test-file.txt", "test-file.txt");

        String payload = objectMapper.writeValueAsString(event);

        when(minioStorageService.downloadOriginalFile("uploads/test-file.txt"))
                .thenReturn(new ByteArrayInputStream("Test content".getBytes()));

        kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertTrue(inboxEventRepository.existsById(event.eventId()));
            List<OutboxEvent> outboxEvents = outboxEventRepository.findAll(); assertEquals(1, outboxEvents.size());
            assertEquals(OutboxStatus.SENT, outboxEvents.get(0).getStatus()); });

        kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(4)).untilAsserted(() -> {
            assertEquals(1, inboxEventRepository.count());
            assertEquals(1, outboxEventRepository.count()); });

    }
}