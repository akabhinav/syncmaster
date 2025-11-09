package com.syncmaster.connector.source.file;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

/**
 * Configuration for JSON File Source
 *
 * @param filePath     Path to JSON file
 * @param isJsonLines  True for JSON Lines format (one object per line), false for JSON array
 * @param charset      Character encoding
 * @param sampleSize   Number of records to sample for schema detection
 */
public record JsonFileConfig(
    String filePath,
    boolean isJsonLines,
    Charset charset,
    int sampleSize
) {
    public JsonFileConfig {
        if (filePath == null || filePath.isBlank()) {
            throw new IllegalArgumentException("File path cannot be null or empty");
        }
        if (charset == null) {
            charset = StandardCharsets.UTF_8;
        }
        if (sampleSize < 1) {
            throw new IllegalArgumentException("Sample size must be at least 1");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String filePath;
        private boolean isJsonLines = false;
        private Charset charset = StandardCharsets.UTF_8;
        private int sampleSize = 100;

        public Builder filePath(String filePath) {
            this.filePath = filePath;
            return this;
        }

        public Builder isJsonLines(boolean isJsonLines) {
            this.isJsonLines = isJsonLines;
            return this;
        }

        public Builder charset(Charset charset) {
            this.charset = charset;
            return this;
        }

        public Builder sampleSize(int sampleSize) {
            this.sampleSize = sampleSize;
            return this;
        }

        public JsonFileConfig build() {
            return new JsonFileConfig(filePath, isJsonLines, charset, sampleSize);
        }
    }
}
