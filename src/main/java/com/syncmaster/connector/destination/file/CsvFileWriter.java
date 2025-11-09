package com.syncmaster.connector.destination.file;

import com.syncmaster.model.DataRecord;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.zip.GZIPOutputStream;

/**
 * CSV File Destination Writer with comprehensive features
 *
 * Features:
 * - Compression support (gzip)
 * - File rotation by size/count
 * - Atomic writes (temp file + rename)
 * - Thread-safe writing
 */
public class CsvFileWriter implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(CsvFileWriter.class);

    private final CsvFileWriterConfig config;
    private CSVPrinter csvPrinter;
    private BufferedWriter writer;
    private OutputStream outputStream;
    private int recordCount = 0;
    private int fileIndex = 0;
    private Path currentFilePath;
    private Set<String> headers;

    public CsvFileWriter(CsvFileWriterConfig config) throws IOException {
        this.config = config;
        openNewFile();
        log.info("CSV File Writer initialized for path: {}", config.filePath());
    }

    public synchronized void write(DataRecord record) throws IOException {
        write(List.of(record));
    }

    public synchronized void write(List<DataRecord> records) throws IOException {
        for (DataRecord record : records) {
            // Check if rotation needed
            if (shouldRotate()) {
                rotate();
            }

            // Initialize headers from first record
            if (headers == null) {
                headers = new LinkedHashSet<>(record.data().keySet());
            }

            // Write record
            List<Object> values = new ArrayList<>();
            for (String header : headers) {
                values.add(record.data().get(header));
            }

            csvPrinter.printRecord(values);
            recordCount++;
        }

        if (config.autoFlush()) {
            flush();
        }
    }

    private boolean shouldRotate() {
        if (config.maxRecordsPerFile() > 0 && recordCount >= config.maxRecordsPerFile()) {
            return true;
        }

        if (config.maxFileSizeBytes() > 0) {
            try {
                long fileSize = Files.size(currentFilePath);
                return fileSize >= config.maxFileSizeBytes();
            } catch (IOException e) {
                log.warn("Failed to check file size", e);
            }
        }

        return false;
    }

    private void rotate() throws IOException {
        log.info("Rotating file at {} records", recordCount);
        close();
        fileIndex++;
        recordCount = 0;
        openNewFile();
    }

    private void openNewFile() throws IOException {
        String filePath = config.filePath();

        // Add index if rotating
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

        // Create parent directories if needed
        if (currentFilePath.getParent() != null) {
            Files.createDirectories(currentFilePath.getParent());
        }

        // Use temp file for atomic writes
        Path tempPath = config.atomicWrites()
            ? Path.of(filePath + ".tmp")
            : currentFilePath;

        outputStream = new BufferedOutputStream(Files.newOutputStream(tempPath));

        // Add compression if configured
        if (config.compression() == FileCompression.GZIP) {
            outputStream = new GZIPOutputStream(outputStream);
        }

        writer = new BufferedWriter(new OutputStreamWriter(outputStream));

        CSVFormat format = CSVFormat.DEFAULT.builder()
            .setDelimiter(config.delimiter())
            .setQuote(config.quote())
            .setHeader(headers != null ? headers.toArray(new String[0]) : null)
            .build();

        csvPrinter = new CSVPrinter(writer, format);
    }

    public void flush() throws IOException {
        if (csvPrinter != null) {
            csvPrinter.flush();
        }
    }

    @Override
    public void close() throws IOException {
        if (csvPrinter != null) {
            csvPrinter.close();
        }
        if (writer != null) {
            writer.close();
        }
        if (outputStream != null) {
            outputStream.close();
        }

        // Atomic rename if using temp file
        if (config.atomicWrites() && currentFilePath != null) {
            Path tempPath = Path.of(currentFilePath.toString() + ".tmp");
            if (Files.exists(tempPath)) {
                Files.move(tempPath, currentFilePath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            }
        }

        log.info("CSV File Writer closed");
    }

    public int getRecordCount() {
        return recordCount;
    }

    public int getFileIndex() {
        return fileIndex;
    }
}
