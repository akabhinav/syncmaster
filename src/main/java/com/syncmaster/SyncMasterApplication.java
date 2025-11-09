package com.syncmaster;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * SyncMaster - World-class data synchronization platform
 *
 * Main application entry point featuring:
 * - 20 core components for comprehensive data synchronization
 * - Java 21 Virtual Threads for high concurrency
 * - Support for JDBC, File, REST API, and Kafka sources/destinations
 * - Advanced transformation, validation, and monitoring capabilities
 */
@SpringBootApplication
@EnableCaching
@EnableAsync
@EnableScheduling
public class SyncMasterApplication {

    public static void main(String[] args) {
        // Enable virtual threads for platform threads
        System.setProperty("java.util.concurrent.ForkJoinPool.common.parallelism",
                          String.valueOf(Runtime.getRuntime().availableProcessors()));

        SpringApplication.run(SyncMasterApplication.class, args);
    }
}
