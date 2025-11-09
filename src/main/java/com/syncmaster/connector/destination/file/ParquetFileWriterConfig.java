package com.syncmaster.connector.destination.file;

public record ParquetFileWriterConfig(
    String filePath,
    FileCompression compression
) {
    public ParquetFileWriterConfig {
        if (filePath == null || filePath.isBlank()) {
            throw new IllegalArgumentException("File path cannot be null or empty");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String filePath;
        private FileCompression compression = FileCompression.SNAPPY;

        public Builder filePath(String filePath) {
            this.filePath = filePath;
            return this;
        }

        public Builder compression(FileCompression compression) {
            this.compression = compression;
            return this;
        }

        public ParquetFileWriterConfig build() {
            return new ParquetFileWriterConfig(filePath, compression);
        }
    }
}
