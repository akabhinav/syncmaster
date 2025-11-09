package com.syncmaster.connector.destination.file;

public record JsonFileWriterConfig(
    String filePath,
    boolean isJsonLines,
    FileCompression compression,
    int maxRecordsPerFile,
    boolean atomicWrites,
    boolean autoFlush
) {
    public JsonFileWriterConfig {
        if (filePath == null || filePath.isBlank()) {
            throw new IllegalArgumentException("File path cannot be null or empty");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String filePath;
        private boolean isJsonLines = false;
        private FileCompression compression = FileCompression.NONE;
        private int maxRecordsPerFile = 0;
        private boolean atomicWrites = true;
        private boolean autoFlush = false;

        public Builder filePath(String filePath) {
            this.filePath = filePath;
            return this;
        }

        public Builder isJsonLines(boolean isJsonLines) {
            this.isJsonLines = isJsonLines;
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

        public Builder atomicWrites(boolean atomicWrites) {
            this.atomicWrites = atomicWrites;
            return this;
        }

        public Builder autoFlush(boolean autoFlush) {
            this.autoFlush = autoFlush;
            return this;
        }

        public JsonFileWriterConfig build() {
            return new JsonFileWriterConfig(filePath, isJsonLines, compression,
                maxRecordsPerFile, atomicWrites, autoFlush);
        }
    }
}
