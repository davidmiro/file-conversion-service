package dev.david.file_conversion_service.service;

import dev.david.file_conversion_service.converter.Converter;
import dev.david.file_conversion_service.converter.FileType;
import dev.david.file_conversion_service.detector.FileTypeDetector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.*;


@ExtendWith(MockitoExtension.class)
class FileConversionServiceTest {

    @Mock
    private MinioStorageService minioStorageService;

    @Mock
    private FileTypeDetector fileTypeDetector;

    @Mock
    private Converter converter;

    private FileConversionService fileConversionService;

    @BeforeEach
    void setUp() {
        fileConversionService = new FileConversionService(
                List.of(converter),
                minioStorageService,
                fileTypeDetector
        );
    }

    @Test
    void convert_shouldDownloadConvertAndUploadPdf_whenConverterExists() throws Exception {

        byte[] inputBytes = "hello".getBytes();
        byte[] pdfBytes = "pdf-data".getBytes();

        when(minioStorageService.downloadOriginalFile("uploads/doc.txt"))
                .thenReturn(new ByteArrayInputStream(inputBytes));
        when(converter.supports(FileType.TXT)).thenReturn(true);
        when(converter.convert(any(InputStream.class))).thenReturn(pdfBytes);
        when(fileTypeDetector.detect(inputBytes)).thenReturn(FileType.TXT);

        String resultKey = fileConversionService.convert("uploads/doc.txt", "doc.txt");

        assertEquals("uploads/doc.txt.pdf", resultKey);
        verify(minioStorageService).uploadConvertedFile(eq((long) pdfBytes.length),
                eq("uploads/doc.txt.pdf"), any(InputStream.class));

    }

    @Test
    void convert_shouldThrowException_whenNoConverterSupportsFileType() throws Exception {

        byte[] inputBytes = "hello".getBytes();
        byte[] pdfBytes = "pdf-data".getBytes();

        when(minioStorageService.downloadOriginalFile("uploads/unknown.bin"))
                .thenReturn(new ByteArrayInputStream(inputBytes));

        when(fileTypeDetector.detect(inputBytes)).thenReturn(FileType.TXT   );
        when(converter.supports(any())).thenReturn(false);

        assertThrows(IllegalArgumentException.class, () ->
                fileConversionService.convert("uploads/unknown.bin", "unknown.bin"));
        verify(minioStorageService, never()).uploadConvertedFile(anyLong(), anyString(), any());
    }
}