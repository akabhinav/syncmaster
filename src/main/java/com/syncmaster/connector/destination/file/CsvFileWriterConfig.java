package com.syncmaster.connector.destination.file;

public record CsvFileWriterConfig(
    String filePath,
    char delimiter,
    char quote,
    FileCompression compression,
    int maxRecordsPerFile,
    long maxFileSizeBytes,
    boolean atomicWrites,
    boolean autoFlush
) {
    public CsvFileWriterConfig {
        if (filePath == null || filePath.isBlank()) {
            throw new IllegalArgumentException("File path cannot be null or empty");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String filePath;
        private char delimiter = ',';
        private char quote = '"';
        private FileCompression compression = FileCompression.NONE;
        private int maxRecordsPerFile = 0;
        private long maxFileSizeBytes = 0;
        private boolean atomicWrites = true;
        private boolean autoFlush = false;

        public Builder filePath(String filePath) {
            this.filePath = filePath;
            return this;
        }

        public Builder delimiter(char delimiter) {
            this.delimiter = delimiter;
            return this;
        }

        public Builder quote(char quote) {
            this.quote = quote;
            return this;
        }

        public Builder compression(FileCompression compression) {
            this.compression = compression;
            return this;
        }

        public Builder maxRecordsPerFile(int maxRecordsPerFile) {
            this.maxRecordsPerFile = maxRecordsPerFile;
            return this;
        }

        public Builder maxFileSizeBytes(long maxFileSizeBytes) {
            this.maxFileSizeBytes = maxFileSizeBytes;
            return this;
        }

        public Builder atomicWrites(boolean atomicWrites) {
            this.atomicWrites = atomicWrites;
            return this;
        }

        public Builder autoFlush(boolean autoFlush) {
            this.autoFlush = autoFlush;
            return this;
        }

        public CsvFileWriterConfig build() {
            return new CsvFileWriterConfig(filePath, delimiter, quote, compression,
                maxRecordsPerFile, maxFileSizeBytes, atomicWrites, autoFlush);
        }
    }
}
