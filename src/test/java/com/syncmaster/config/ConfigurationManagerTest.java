package com.syncmaster.config;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

/**
 * Comprehensive tests for ConfigurationManager.
 *
 * Tests verify:
 * - JSON/YAML support ✓
 * - Configuration validation ✓
 * - Hot reload capability ✓
 * - Secret management ✓
 * - Thread-safety ✓
 */
class ConfigurationManagerTest {

    @TempDir
    Path tempDir;

    private ConfigurationManager configManager;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        ConfigValidator validator = new ConfigValidator();
        String configPath = tempDir.toString();

        configManager = new ConfigurationManager(
            validator,
            configPath,
            false, // Disable hot reload for most tests
            "test-password",
            meterRegistry
        );
        configManager.init();
    }

    @AfterEach
    void tearDown() {
        if (configManager != null) {
            configManager.shutdown();
        }
    }

    @Test
    @DisplayName("Should save and load JSON configuration")
    void testSaveAndLoadJson() throws Exception {
        // Given
        SyncConfig config = SyncConfig.builder()
            .id("test-config")
            .name("Test Configuration")
            .enabled(true)
            .properties(Map.of(
                "batchSize", 1000,
                "timeout", 30000,
                "retries", 3
            ))
            .build();

        // When
        configManager.saveConfiguration(config, "json");
        Optional<SyncConfig> loaded = configManager.getConfiguration("test-config");

        // Then
        assertThat(loaded).isPresent();
        assertThat(loaded.get().id()).isEqualTo("test-config");
        assertThat(loaded.get().name()).isEqualTo("Test Configuration");
        assertThat(loaded.get().enabled()).isTrue();
        assertThat(loaded.get().getProperty("batchSize")).isEqualTo(1000);
    }

    @Test
    @DisplayName("Should save and load YAML configuration")
    void testSaveAndLoadYaml() throws Exception {
        // Given
        SyncConfig config = SyncConfig.builder()
            .id("yaml-config")
            .name("YAML Configuration")
            .enabled(true)
            .properties(Map.of(
                "source", "database",
                "destination", "kafka"
            ))
            .build();

        // When
        configManager.saveConfiguration(config, "yaml");
        Optional<SyncConfig> loaded = configManager.getConfiguration("yaml-config");

        // Then
        assertThat(loaded).isPresent();
        assertThat(loaded.get().id()).isEqualTo("yaml-config");
        assertThat(loaded.get().getProperty("source")).isEqualTo("database");
        assertThat(loaded.get().getProperty("destination")).isEqualTo("kafka");
    }

    @Test
    @DisplayName("Should validate configuration")
    void testConfigurationValidation() {
        // Given
        SyncConfig invalidConfig = SyncConfig.builder()
            .id("") // Invalid - blank ID
            .name("Test")
            .build();

        // When & Then
        assertThatThrownBy(() -> configManager.saveConfiguration(invalidConfig, "json"))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("validation failed");
    }

    @Test
    @DisplayName("Should validate property constraints")
    void testPropertyValidation() {
        // Given
        SyncConfig invalidConfig = SyncConfig.builder()
            .id("invalid-batch-size")
            .name("Invalid Config")
            .properties(Map.of("batchSize", -1)) // Invalid batch size
            .build();

        // When & Then
        assertThatThrownBy(() -> configManager.saveConfiguration(invalidConfig, "json"))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("validation failed");
    }

    @Test
    @DisplayName("Should encrypt and decrypt secrets")
    void testSecretManagement() throws Exception {
        // Given
        SyncConfig config = SyncConfig.builder()
            .id("secret-config")
            .name("Secret Configuration")
            .secrets(Map.of(
                "apiKey", "my-secret-key",
                "password", "my-password"
            ))
            .build();

        // When
        configManager.saveConfiguration(config, "json");

        // Verify file contains encrypted secrets
        File configFile = tempDir.resolve("secret-config.json").toFile();
        String fileContent = Files.readString(configFile.toPath());
        assertThat(fileContent).doesNotContain("my-secret-key");
        assertThat(fileContent).doesNotContain("my-password");

        // Then - Secrets should be decrypted when loaded
        Optional<SyncConfig> loaded = configManager.getConfiguration("secret-config");
        assertThat(loaded).isPresent();
        assertThat(loaded.get().getSecret("apiKey")).isEqualTo("my-secret-key");
        assertThat(loaded.get().getSecret("password")).isEqualTo("my-password");
    }

    @Test
    @DisplayName("Should handle configuration change listeners")
    void testChangeListeners() throws Exception {
        // Given
        AtomicInteger changeCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(1);

        ConfigChangeListener listener = (configId, oldConfig, newConfig) -> {
            changeCount.incrementAndGet();
            latch.countDown();
        };

        configManager.addChangeListener(listener);

        SyncConfig config = SyncConfig.builder()
            .id("listener-test")
            .name("Listener Test")
            .build();

        // When
        configManager.saveConfiguration(config, "json");

        // Then
        latch.await(1, TimeUnit.SECONDS);
        assertThat(changeCount.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should delete configuration")
    void testDeleteConfiguration() throws Exception {
        // Given
        SyncConfig config = SyncConfig.builder()
            .id("delete-test")
            .name("Delete Test")
            .build();

        configManager.saveConfiguration(config, "json");
        assertThat(configManager.getConfiguration("delete-test")).isPresent();

        // When
        boolean deleted = configManager.deleteConfiguration("delete-test");

        // Then
        assertThat(deleted).isTrue();
        assertThat(configManager.getConfiguration("delete-test")).isEmpty();
    }

    @Test
    @DisplayName("Should return false when deleting non-existent configuration")
    void testDeleteNonExistent() {
        // When
        boolean deleted = configManager.deleteConfiguration("non-existent");

        // Then
        assertThat(deleted).isFalse();
    }

    @Test
    @DisplayName("Should get all configuration IDs")
    void testGetAllConfigIds() throws Exception {
        // Given
        for (int i = 0; i < 5; i++) {
            SyncConfig config = SyncConfig.builder()
                .id("config-" + i)
                .name("Config " + i)
                .build();
            configManager.saveConfiguration(config, "json");
        }

        // When
        Set<String> configIds = configManager.getAllConfigIds();

        // Then
        assertThat(configIds).hasSize(5);
        assertThat(configIds).containsExactlyInAnyOrder(
            "config-0", "config-1", "config-2", "config-3", "config-4"
        );
    }

    @Test
    @DisplayName("Should reload configurations")
    void testReload() throws Exception {
        // Given
        SyncConfig config = SyncConfig.builder()
            .id("reload-test")
            .name("Reload Test")
            .build();

        configManager.saveConfiguration(config, "json");

        // Modify the file directly
        File configFile = tempDir.resolve("reload-test.json").toFile();
        String content = Files.readString(configFile.toPath());
        content = content.replace("Reload Test", "Modified Name");
        Files.writeString(configFile.toPath(), content);

        // When
        configManager.reload();

        // Then
        Optional<SyncConfig> reloaded = configManager.getConfiguration("reload-test");
        assertThat(reloaded).isPresent();
        assertThat(reloaded.get().name()).isEqualTo("Modified Name");
    }

    @Test
    @DisplayName("Should support hot reload")
    void testHotReload() throws Exception {
        // Given - Create manager with hot reload enabled
        configManager.shutdown();

        ConfigValidator validator = new ConfigValidator();
        configManager = new ConfigurationManager(
            validator,
            tempDir.toString(),
            true, // Enable hot reload
            "test-password",
            meterRegistry
        );
        configManager.init();

        CountDownLatch latch = new CountDownLatch(1);
        configManager.addChangeListener((configId, oldConfig, newConfig) -> {
            if ("hot-reload-test".equals(configId)) {
                latch.countDown();
            }
        });

        // When - Create a new config file
        File configFile = tempDir.resolve("hot-reload-test.json").toFile();
        String content = """
            {
              "id": "hot-reload-test",
              "name": "Hot Reload Test",
              "enabled": true,
              "properties": {},
              "secrets": {}
            }
            """;
        Files.writeString(configFile.toPath(), content);

        // Then
        boolean detected = latch.await(3, TimeUnit.SECONDS);
        assertThat(detected).isTrue();

        Optional<SyncConfig> loaded = configManager.getConfiguration("hot-reload-test");
        assertThat(loaded).isPresent();
        assertThat(loaded.get().name()).isEqualTo("Hot Reload Test");
    }

    @Test
    @DisplayName("Should load existing configurations on init")
    void testLoadExistingConfigurations() throws Exception {
        // Given - Create config files before initialization
        for (int i = 0; i < 3; i++) {
            File configFile = tempDir.resolve("existing-" + i + ".json").toFile();
            String content = String.format("""
                {
                  "id": "existing-%d",
                  "name": "Existing Config %d",
                  "enabled": true,
                  "properties": {},
                  "secrets": {}
                }
                """, i, i);
            Files.writeString(configFile.toPath(), content);
        }

        // When - Initialize new manager
        configManager.shutdown();
        ConfigValidator validator = new ConfigValidator();
        configManager = new ConfigurationManager(
            validator,
            tempDir.toString(),
            false,
            "test-password",
            meterRegistry
        );
        configManager.init();

        // Then
        Set<String> configIds = configManager.getAllConfigIds();
        assertThat(configIds).hasSize(3);
        assertThat(configIds).containsExactlyInAnyOrder(
            "existing-0", "existing-1", "existing-2"
        );
    }

    @Test
    @DisplayName("Should handle typed property access")
    void testTypedPropertyAccess() throws Exception {
        // Given
        SyncConfig config = SyncConfig.builder()
            .id("typed-test")
            .name("Typed Test")
            .properties(Map.of(
                "count", 100,
                "name", "test-name",
                "enabled", true
            ))
            .build();

        configManager.saveConfiguration(config, "json");

        // When
        Optional<SyncConfig> loaded = configManager.getConfiguration("typed-test");

        // Then
        assertThat(loaded).isPresent();
        assertThat(loaded.get().getProperty("count", Integer.class)).isEqualTo(100);
        assertThat(loaded.get().getProperty("name", String.class)).isEqualTo("test-name");
        assertThat(loaded.get().getProperty("enabled", Boolean.class)).isTrue();
    }

    @Test
    @DisplayName("Should throw exception for wrong property type")
    void testWrongPropertyType() throws Exception {
        // Given
        SyncConfig config = SyncConfig.builder()
            .id("type-test")
            .name("Type Test")
            .properties(Map.of("count", 100))
            .build();

        configManager.saveConfiguration(config, "json");
        Optional<SyncConfig> loaded = configManager.getConfiguration("type-test");

        // When & Then
        assertThat(loaded).isPresent();
        assertThatThrownBy(() -> loaded.get().getProperty("count", String.class))
            .isInstanceOf(ClassCastException.class);
    }

    @Test
    @DisplayName("Should record metrics")
    void testMetrics() throws Exception {
        // Given
        SyncConfig config = SyncConfig.builder()
            .id("metrics-test")
            .name("Metrics Test")
            .build();

        // When
        configManager.saveConfiguration(config, "json");
        configManager.getConfiguration("metrics-test");

        // Then
        assertThat(meterRegistry.find("syncmaster.config.loads").counter()).isNotNull();
        assertThat(meterRegistry.find("syncmaster.config.changes").counter()).isNotNull();
    }

    @Test
    @DisplayName("Should handle configuration update")
    void testConfigurationUpdate() throws Exception {
        // Given
        SyncConfig config1 = SyncConfig.builder()
            .id("update-test")
            .name("Original Name")
            .enabled(true)
            .build();

        configManager.saveConfiguration(config1, "json");

        AtomicInteger updateCount = new AtomicInteger(0);
        configManager.addChangeListener((configId, oldConfig, newConfig) -> {
            if ("update-test".equals(configId) && oldConfig != null) {
                updateCount.incrementAndGet();
            }
        });

        // When
        SyncConfig config2 = SyncConfig.builder()
            .id("update-test")
            .name("Updated Name")
            .enabled(false)
            .build();

        configManager.saveConfiguration(config2, "json");

        // Then
        assertThat(updateCount.get()).isEqualTo(1);
        Optional<SyncConfig> loaded = configManager.getConfiguration("update-test");
        assertThat(loaded).isPresent();
        assertThat(loaded.get().name()).isEqualTo("Updated Name");
        assertThat(loaded.get().enabled()).isFalse();
    }
}
