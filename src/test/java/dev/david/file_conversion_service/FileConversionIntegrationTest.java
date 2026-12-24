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
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;

import javax.imageio.ImageIO;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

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

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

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
                .stream(new ByteArrayInputStream(content), content.length, -1).build());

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

    @Test
    void shouldPublishCompletedEventToKafka() throws Exception {
        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "test-file.txt", "test-file.txt");

        try (Consumer<String, String> consumer = createConsumer()) {
            byte[] content = "Test content".getBytes();
            minioClient.putObject(PutObjectArgs.builder().bucket(minioProperties.getUploadsBucket())
                    .object("test-file.txt")
                    .stream(new ByteArrayInputStream(content), content.length, -1).build());

            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();

            FileConversionCompletedEvent completedEvent = awaitCompletedEvent(consumer, event.eventId());
            assertEquals(event.eventId(), completedEvent.originalEventId());
            assertEquals(ConversionStatus.SUCCESS, completedEvent.status());

        } finally {
            minioStorageService.deleteOriginalFile("test-file.txt");
            minioStorageService.deleteConvertedFile("test-file.txt.pdf");
        }
    }

    @Test
    void shouldSaveFailedOutboxEvent_whenFileFormatIsUnsupported() throws Exception {
        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "test-file.exe", "test-file.exe");

        String payload = objectMapper.writeValueAsString(event);

        byte[] content = new byte[]{0x4D, 0x5A, (byte) 0x90, 0x00, 0x03, 0x00};
        try {

            minioClient.putObject(PutObjectArgs.builder().bucket(minioProperties.getUploadsBucket())
                    .object("test-file.exe")
                    .stream(new ByteArrayInputStream(content), content.length, -1).build());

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
        } finally {
            minioStorageService.deleteOriginalFile("test-file.exe");
        }
    }

    @Test
    void shouldSaveFailedOutboxEvent_whenFileIsEmpty() throws Exception {
        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "test-file.txt", "test-file.txt");
        String payload = objectMapper.writeValueAsString(event);

        byte[] content = new byte[0];
        try {
            minioClient.putObject(PutObjectArgs.builder().bucket(minioProperties.getUploadsBucket())
                    .object("test-file.txt")
                    .stream(new ByteArrayInputStream(content), content.length, -1).build());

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
        } finally {
            minioStorageService.deleteOriginalFile("test-file.txt");
        }
    }

    @Test
    void shouldSaveFailedOutboxEvent_whenFileIsCorrupt() throws Exception {

        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "corrupted.png", "corrupted.png");
        String payload = objectMapper.writeValueAsString(event);

        byte[] content = new byte[]{(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x01};

        try {
            minioClient.putObject(PutObjectArgs.builder().bucket(minioProperties.getUploadsBucket())
                    .object("corrupted.png")
                    .stream(new ByteArrayInputStream(content), content.length, -1).build());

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
        } finally {
            minioStorageService.deleteOriginalFile("corrupted.png");

        }
    }

    @Test
    void shouldConvertPngToPdf() throws Exception {


        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "test-file.png", "test-file.png");

        try (Consumer<String, String> consumer = createConsumer()) {

            BufferedImage image = new BufferedImage(10, 10, BufferedImage.TYPE_INT_RGB);
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            ImageIO.write(image, "png", baos);
            byte[] content = baos.toByteArray();

            minioClient.putObject(PutObjectArgs.builder().bucket(minioProperties.getUploadsBucket())
                    .object("test-file.png")
                    .stream(new ByteArrayInputStream(content), content.length, -1).build());

            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();

            FileConversionCompletedEvent completedEvent = awaitCompletedEvent(consumer, event.eventId());
            assertEquals(event.eventId(), completedEvent.originalEventId());
            assertEquals(ConversionStatus.SUCCESS, completedEvent.status());

        } finally {
            minioStorageService.deleteOriginalFile("test-file.png");
            minioStorageService.deleteConvertedFile("test-file.png.pdf");
        }

    }

    @Test
    void shouldConvertJpgToPdf() throws Exception {

        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "test-file.jpg", "test-file.jpg");

        try (Consumer<String, String> consumer = createConsumer()) {

            BufferedImage image = new BufferedImage(10, 10, BufferedImage.TYPE_INT_RGB);
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            ImageIO.write(image, "jpg", baos);
            byte[] content = baos.toByteArray();

            minioClient.putObject(PutObjectArgs.builder().bucket(minioProperties.getUploadsBucket())
                    .object("test-file.jpg")
                    .stream(new ByteArrayInputStream(content), content.length, -1).build());

            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();

            FileConversionCompletedEvent completedEvent = awaitCompletedEvent(consumer, event.eventId());
            assertEquals(event.eventId(), completedEvent.originalEventId());
            assertEquals(ConversionStatus.SUCCESS, completedEvent.status());

        } finally {
            minioStorageService.deleteOriginalFile("test-file.jpg");
            minioStorageService.deleteConvertedFile("test-file.jpg.pdf");
        }
    }

    @Test
    void shouldConvertZipToPdf() throws Exception {

        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "test-file.zip", "test-file.zip");

        try (Consumer<String, String> consumer = createConsumer()) {

            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            try (ZipOutputStream zos = new ZipOutputStream(baos)) {
                zos.putNextEntry(new ZipEntry("hello.txt"));
                zos.write("Hello from zip".getBytes());
                zos.closeEntry();
            }
            byte[] content = baos.toByteArray();

            minioClient.putObject(PutObjectArgs.builder().bucket(minioProperties.getUploadsBucket())
                    .object("test-file.zip")
                    .stream(new ByteArrayInputStream(content), content.length, -1).build());

            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("file.conversion.requested", event.eventId().toString(), payload).get();

            FileConversionCompletedEvent completedEvent = awaitCompletedEvent(consumer, event.eventId());
            assertEquals(event.eventId(), completedEvent.originalEventId());
            assertEquals(ConversionStatus.SUCCESS, completedEvent.status());

        } finally {
            minioStorageService.deleteOriginalFile("test-file.zip");
            minioStorageService.deleteConvertedFile("test-file.zip.pdf");
        }
    }

    private Consumer<String, String> createConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafkaBroker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "file.conversion.completed");
        return consumer;
    }

    private FileConversionCompletedEvent awaitCompletedEvent(
            Consumer<String, String> consumer, UUID expectedEventId) {
        AtomicReference<FileConversionCompletedEvent> result = new AtomicReference<>();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> record : records) {
                FileConversionCompletedEvent event = objectMapper.readValue(
                        record.value(), FileConversionCompletedEvent.class);
                if (expectedEventId.equals(event.originalEventId())) {
                    result.set(event);
                }
            }
            assertNotNull(result.get(), "Completed event not found for eventId: " + expectedEventId);
        });

        return result.get();
    }
}