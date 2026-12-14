package dev.david.file_conversion_service.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.david.file_conversion_service.dto.ConversionStatus;
import dev.david.file_conversion_service.dto.FileConversionCompletedEvent;
import dev.david.file_conversion_service.dto.FileConversionRequestedEvent;
import dev.david.file_conversion_service.dto.OutboxStatus;
import dev.david.file_conversion_service.model.InboxEvent;
import dev.david.file_conversion_service.model.OutboxEvent;
import dev.david.file_conversion_service.repository.InboxEventRepository;
import dev.david.file_conversion_service.repository.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ConversionEventHandlerTest {

    @Mock
    private InboxEventRepository inboxEventRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private FileConversionService fileConversionService;

    @Mock
    private ObjectMapper objectMapper;

    @InjectMocks
    private ConversionEventHandler conversionEventHandler;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(
                conversionEventHandler, "completedTopic", "file.conversion.completed"
        );
    }

    @Test
    void handle_shouldSkipProcessing_whenEventAlreadyProcessed() throws Exception {

        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "uploads/test-file.txt", "test-file.txt");

        when(inboxEventRepository.existsById(event.eventId())).thenReturn(true);

        conversionEventHandler.handle(event);

        verify(fileConversionService, never()).convert(event.filePath(), event.originalFileName());
    }

    @Test
    void handle_shouldProcessSuccessfullyAndSaveToOutbox() throws Exception {

        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "uploads/test-file.txt", "test-file.txt");

        when(inboxEventRepository.existsById(event.eventId())).thenReturn(false);
        when(fileConversionService.convert(event.filePath(), event.originalFileName()))
                .thenReturn("converted/test-file.pdf");
        when(objectMapper.writeValueAsString(any())).thenReturn("{\"status\":\"COMPLETED\"}");

        conversionEventHandler.handle(event);

        verify(inboxEventRepository).save(any(InboxEvent.class));
        verify(fileConversionService).convert(event.filePath(), event.originalFileName());
        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());

        OutboxEvent savedOutbox = outboxCaptor.getValue();

        assertEquals("file.conversion.completed", savedOutbox.getTopic());
        assertEquals(event.eventId().toString(), savedOutbox.getKey());
        assertEquals("{\"status\":\"COMPLETED\"}", savedOutbox.getPayload());
        assertEquals(OutboxStatus.PENDING, savedOutbox.getStatus());

    }

    @Test
    void handle_shouldSaveFailedOutboxEvent_whenConversionFails() throws Exception {

        FileConversionRequestedEvent event = new FileConversionRequestedEvent(
                UUID.randomUUID(), "uploads/test-file.txt", "test-file.txt");


        when(fileConversionService.convert(event.filePath(), event.originalFileName()))
                .thenThrow(new RuntimeException("Conversion error"));
        when(objectMapper.writeValueAsString(any())).thenReturn("{\"status\":\"FAILED\"}");

        conversionEventHandler.handle(event);

        ArgumentCaptor<FileConversionCompletedEvent> completedEventCaptor =
                ArgumentCaptor.forClass(FileConversionCompletedEvent.class);

        verify(objectMapper).writeValueAsString(completedEventCaptor.capture());
        FileConversionCompletedEvent capturedEvent = completedEventCaptor.getValue();

        assertEquals(ConversionStatus.FAILED, capturedEvent.status());
        assertEquals(event.eventId(), capturedEvent.originalEventId());
        assertEquals("Conversion error", capturedEvent.errorMessage());
        assertNull(capturedEvent.convertedObjectKey());

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(inboxEventRepository).save(any(InboxEvent.class));
        verify(outboxEventRepository).save(outboxCaptor.capture());

        OutboxEvent savedOutbox = outboxCaptor.getValue();
        assertEquals(OutboxStatus.PENDING, savedOutbox.getStatus());
        assertEquals("{\"status\":\"FAILED\"}", savedOutbox.getPayload());
    }
}