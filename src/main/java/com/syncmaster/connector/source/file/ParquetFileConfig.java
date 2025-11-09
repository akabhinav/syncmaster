package com.syncmaster.connector.source.file;

/**
 * Configuration for Parquet File Source
 *
 * @param filePath Path to Parquet file
 */
public record ParquetFileConfig(
    String filePath
) {
    public ParquetFileConfig {
        if (filePath == null || filePath.isBlank()) {
            throw new IllegalArgumentException("File path cannot be null or empty");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String filePath;

        public Builder filePath(String filePath) {
            this.filePath = filePath;
            return this;
        }

        public ParquetFileConfig build() {
            return new ParquetFileConfig(filePath);
        }
    }
}
