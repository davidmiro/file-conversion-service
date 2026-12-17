package dev.david.file_conversion_service;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.david.file_conversion_service.config.MinioProperties;
import dev.david.file_conversion_service.dto.ConversionStatus;
import dev.david.file_conversion_service.dto.FileConversionCompletedEvent;
import dev.david.file_conversion_service.dto.FileConversionRequestedEvent;
import dev.david.file_conversion_service.dto.OutboxStatus;
import dev.david.file_conversion_service.model.OutboxEvent;
import dev.david.file_conversion_service.repository.InboxEventRepository;
import dev.david.file_conversion_service.repository.OutboxEventRepository;
import dev.david.file_conversion_service.service.MinioStorageService;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.List;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;

@SpringBootTest
@ActiveProfiles("dev")
@EmbeddedKafka(
        partitions = 1,
        topics = {"file.conversion.requested", "file.conversion.completed"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)

public class FileConversionIntegrationTest {

    @Autowired
    private MinioStorageService minioStorageService;

    @Autowired
    private MinioClient minioClient;

    @Autowired
    private MinioProperties minioProperties;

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
    void shouldProcessConversionEndToEndAndIgnoreDuplicateEvents() throws Exception {

        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "test-file.txt", "test-file.txt");


        byte[] content = "Test content".getBytes();
        minioClient.putObject(PutObjectArgs.builder().bucket(minioProperties.getUploadsBucket())
                .object("test-file.txt")
                .stream(new ByteArrayInputStream(content), content.length, - 1).build());

        String payload = objectMapper.writeValueAsString(event);

        kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();



        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertTrue(inboxEventRepository.existsById(event.eventId()));
            List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();
            assertEquals(1, outboxEvents.size());
            assertEquals(OutboxStatus.SENT, outboxEvents.get(0).getStatus());

            FileConversionCompletedEvent completedEvent = objectMapper.readValue(
                    outboxEvents.get(0).getPayload(), FileConversionCompletedEvent.class);
            assertEquals(ConversionStatus.SUCCESS, completedEvent.status());

            try (InputStream pdfStream = minioStorageService.downloadConvertedFile(completedEvent.convertedObjectKey())) {
                assertTrue(pdfStream.readAllBytes().length > 0);
            }
        });

        kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(4)).untilAsserted(() -> {
            assertEquals(1, inboxEventRepository.count());
            assertEquals(1, outboxEventRepository.count());
        });

        minioStorageService.deleteOriginalFile("test-file.txt");
        minioStorageService.deleteConvertedFile("test-file.txt.pdf");
    }
    @Test
    void shouldSaveFailedOutboxEvent_whenOriginalFileIsMissing() throws Exception {
        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "missing-file.txt", "missing-file.txt");

        String payload = objectMapper.writeValueAsString(event);

        kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertTrue(inboxEventRepository.existsById(event.eventId()));
            List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();
            assertEquals(1, outboxEvents.size());
            assertEquals(OutboxStatus.SENT, outboxEvents.get(0).getStatus());

            FileConversionCompletedEvent completedEvent = objectMapper.readValue(
                    outboxEvents.get(0).getPayload(), FileConversionCompletedEvent.class);
            assertEquals(ConversionStatus.FAILED, completedEvent.status());

            assertNull(completedEvent.convertedObjectKey());
            assertNotNull(completedEvent.errorMessage());
        });
    }
}