package com.syncmaster.connector.source.file;

/**
 * Configuration for CSV File Source
 *
 * @param filePath         Path to CSV file
 * @param skipHeaderRecord Whether to skip header record
 * @param delimiter        Field delimiter (default: comma)
 * @param quote            Quote character (default: double quote)
 * @param sampleSize       Number of records to sample for type inference
 */
public record CsvFileConfig(
    String filePath,
    boolean skipHeaderRecord,
    Character delimiter,
    Character quote,
    int sampleSize
) {
    public CsvFileConfig {
        if (filePath == null || filePath.isBlank()) {
            throw new IllegalArgumentException("File path cannot be null or empty");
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
        private boolean skipHeaderRecord = true;
        private Character delimiter = ',';
        private Character quote = '"';
        private int sampleSize = 100;

        public Builder filePath(String filePath) {
            this.filePath = filePath;
            return this;
        }

        public Builder skipHeaderRecord(boolean skipHeaderRecord) {
            this.skipHeaderRecord = skipHeaderRecord;
            return this;
        }

        public Builder delimiter(Character delimiter) {
            this.delimiter = delimiter;
            return this;
        }

        public Builder quote(Character quote) {
            this.quote = quote;
            return this;
        }

        public Builder sampleSize(int sampleSize) {
            this.sampleSize = sampleSize;
            return this;
        }

        public CsvFileConfig build() {
            return new CsvFileConfig(filePath, skipHeaderRecord, delimiter, quote, sampleSize);
        }
    }
}
