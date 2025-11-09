package com.syncmaster.config;

import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Validates configuration objects.
 */
@Component
public class ConfigValidator {

    /**
     * Validate a configuration.
     *
     * @param config The configuration to validate
     * @return List of validation errors (empty if valid)
     */
    public List<String> validate(SyncConfig config) {
        List<String> errors = new ArrayList<>();

        if (config == null) {
            errors.add("Configuration cannot be null");
            return errors;
        }

        if (config.id() == null || config.id().isBlank()) {
            errors.add("Configuration ID cannot be null or blank");
        }

        if (config.name() == null || config.name().isBlank()) {
            errors.add("Configuration name cannot be null or blank");
        }

        // Validate specific property types if needed
        validateProperties(config.properties(), errors);

        return errors;
    }

    private void validateProperties(Map<String, Object> properties, List<String> errors) {
        // Add custom validation logic here
        // For example, validate required properties, value ranges, etc.

        if (properties.containsKey("batchSize")) {
            Object batchSize = properties.get("batchSize");
            if (batchSize instanceof Number num) {
                if (num.intValue() <= 0 || num.intValue() > 10000) {
                    errors.add("batchSize must be between 1 and 10000");
                }
            }
        }

        if (properties.containsKey("timeout")) {
            Object timeout = properties.get("timeout");
            if (timeout instanceof Number num) {
                if (num.intValue() < 0) {
                    errors.add("timeout cannot be negative");
                }
            }
        }
    }

    /**
     * Check if a configuration is valid.
     *
     * @param config The configuration to check
     * @return true if valid
     */
    public boolean isValid(SyncConfig config) {
        return validate(config).isEmpty();
    }
}
