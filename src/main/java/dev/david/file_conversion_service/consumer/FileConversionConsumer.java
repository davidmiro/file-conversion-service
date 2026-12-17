package dev.david.file_conversion_service.consumer;

import dev.david.file_conversion_service.dto.FileConversionRequestedEvent;
import dev.david.file_conversion_service.service.ConversionEventHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class FileConversionConsumer {

    private final ConversionEventHandler conversionEventHandler;

    @KafkaListener(
            topics = "${spring.kafka.topics.conversion-requested}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(FileConversionRequestedEvent event) {

        log.info("Received conversion request: eventId={}, filePath={}", event.eventId(), event.filePath());
        conversionEventHandler.handle(event);
    }
}