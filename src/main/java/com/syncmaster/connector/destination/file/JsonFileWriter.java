package com.syncmaster.connector.destination.file;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.syncmaster.model.DataRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.*;
import java.util.List;
import java.util.zip.GZIPOutputStream;

/**
 * JSON File Destination Writer
 */
public class JsonFileWriter implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(JsonFileWriter.class);

    private final JsonFileWriterConfig config;
    private final ObjectMapper objectMapper;
    private BufferedWriter writer;
    private OutputStream outputStream;
    private int recordCount = 0;
    private int fileIndex = 0;
    private Path currentFilePath;
    private boolean isFirstRecord = true;

    public JsonFileWriter(JsonFileWriterConfig config) throws IOException {
        this.config = config;
        this.objectMapper = new ObjectMapper();
        openNewFile();
        log.info("JSON File Writer initialized for path: {}", config.filePath());
    }

    public synchronized void write(DataRecord record) throws IOException {
        write(List.of(record));
    }

    public synchronized void write(List<DataRecord> records) throws IOException {
        for (DataRecord record : records) {
            if (shouldRotate()) {
                rotate();
            }

            if (config.isJsonLines()) {
                // JSON Lines format (one object per line)
                String json = objectMapper.writeValueAsString(record.data());
                writer.write(json);
                writer.newLine();
            } else {
                // JSON Array format
                if (!isFirstRecord) {
                    writer.write(",\n");
                }
                String json = objectMapper.writerWithDefaultPrettyPrinter()
                    .writeValueAsString(record.data());
                writer.write(json);
                isFirstRecord = false;
            }

            recordCount++;
        }

        if (config.autoFlush()) {
            writer.flush();
        }
    }

    private boolean shouldRotate() {
        return config.maxRecordsPerFile() > 0 && recordCount >= config.maxRecordsPerFile();
    }

    private void rotate() throws IOException {
        log.info("Rotating file at {} records", recordCount);
        close();
        fileIndex++;
        recordCount = 0;
        isFirstRecord = true;
        openNewFile();
    }

    private void openNewFile() throws IOException {
        String filePath = config.filePath();

        if (fileIndex > 0) {
            Path path = Path.of(filePath);
            String fileName = path.getFileName().toString();
            String extension = "";
            int dotIndex = fileName.lastIndexOf('.');

            if (dotIndex > 0) {
                extension = fileName.substring(dotIndex);
                fileName = fileName.substring(0, dotIndex);
            }

            filePath = path.getParent() != null
                ? path.getParent().resolve(fileName + "_" + fileIndex + extension).toString()
                : fileName + "_" + fileIndex + extension;
        }

        currentFilePath = Path.of(filePath);

        if (currentFilePath.getParent() != null) {
            Files.createDirectories(currentFilePath.getParent());
        }

        Path tempPath = config.atomicWrites()
            ? Path.of(filePath + ".tmp")
            : currentFilePath;

        outputStream = new BufferedOutputStream(Files.newOutputStream(tempPath));

        if (config.compression() == FileCompression.GZIP) {
            outputStream = new GZIPOutputStream(outputStream);
        }

        writer = new BufferedWriter(new OutputStreamWriter(outputStream));

        if (!config.isJsonLines()) {
            writer.write("[\n");
        }
    }

    @Override
    public void close() throws IOException {
        if (writer != null && !config.isJsonLines()) {
            writer.write("\n]");
        }
        if (writer != null) {
            writer.close();
        }
        if (outputStream != null) {
            outputStream.close();
        }

        if (config.atomicWrites() && currentFilePath != null) {
            Path tempPath = Path.of(currentFilePath.toString() + ".tmp");
            if (Files.exists(tempPath)) {
                Files.move(tempPath, currentFilePath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            }
        }

        log.info("JSON File Writer closed");
    }
}
