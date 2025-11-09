package com.syncmaster.config;

/**
 * Listener interface for configuration changes.
 */
@FunctionalInterface
public interface ConfigChangeListener {

    /**
     * Called when a configuration is changed.
     *
     * @param configId The ID of the changed configuration
     * @param oldConfig The old configuration (null if newly created)
     * @param newConfig The new configuration (null if deleted)
     */
    void onConfigChange(String configId, SyncConfig oldConfig, SyncConfig newConfig);
}
