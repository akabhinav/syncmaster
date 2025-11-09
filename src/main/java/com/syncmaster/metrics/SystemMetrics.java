package com.syncmaster.metrics;

/**
 * System-level metrics snapshot.
 */
public record SystemMetrics(
    double cpuUsage,
    long memoryUsed,
    long memoryMax,
    double memoryUsagePercent,
    int activeThreads,
    int virtualThreads,
    long diskSpaceUsed,
    long diskSpaceAvailable
) {
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private double cpuUsage;
        private long memoryUsed;
        private long memoryMax;
        private int activeThreads;
        private int virtualThreads;
        private long diskSpaceUsed;
        private long diskSpaceAvailable;

        public Builder cpuUsage(double cpuUsage) {
            this.cpuUsage = cpuUsage;
            return this;
        }

        public Builder memoryUsed(long memoryUsed) {
            this.memoryUsed = memoryUsed;
            return this;
        }

        public Builder memoryMax(long memoryMax) {
            this.memoryMax = memoryMax;
            return this;
        }

        public Builder activeThreads(int activeThreads) {
            this.activeThreads = activeThreads;
            return this;
        }

        public Builder virtualThreads(int virtualThreads) {
            this.virtualThreads = virtualThreads;
            return this;
        }

        public Builder diskSpaceUsed(long diskSpaceUsed) {
            this.diskSpaceUsed = diskSpaceUsed;
            return this;
        }

        public Builder diskSpaceAvailable(long diskSpaceAvailable) {
            this.diskSpaceAvailable = diskSpaceAvailable;
            return this;
        }

        public SystemMetrics build() {
            double memoryUsagePercent = memoryMax > 0 ?
                ((double) memoryUsed / memoryMax) * 100 : 0;

            return new SystemMetrics(
                cpuUsage, memoryUsed, memoryMax, memoryUsagePercent,
                activeThreads, virtualThreads,
                diskSpaceUsed, diskSpaceAvailable
            );
        }
    }
}
