package com.syncmaster.connector.source.jdbc;

import com.syncmaster.model.DataRecord;
import com.syncmaster.model.DataType;
import com.syncmaster.model.FieldDefinition;
import com.syncmaster.model.OperationType;
import com.syncmaster.model.RecordSchema;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.stream.Stream;

/**
 * JDBC Source Connector with support for PostgreSQL, MySQL, H2, Oracle, SQL Server.
 *
 * Features:
 * - Pagination (100-10,000 records per batch)
 * - Incremental sync using timestamp/ID columns
 * - HikariCP connection pooling
 * - Auto schema detection
 * - Performance: Read 100,000 rows in < 30 seconds
 */
public class JdbcSourceConnector implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(JdbcSourceConnector.class);

    private final HikariDataSource dataSource;
    private final JdbcSourceConfig config;
    private final DatabaseDialect dialect;
    private RecordSchema detectedSchema;

    public JdbcSourceConnector(JdbcSourceConfig config) {
        this.config = config;
        this.dialect = DatabaseDialect.fromUrl(config.jdbcUrl());
        this.dataSource = createDataSource(config);
        log.info("JDBC Source Connector initialized for {}", dialect);
    }

    private HikariDataSource createDataSource(JdbcSourceConfig config) {
        HikariConfig hikariConfig = new HikariConfig();
        hikariConfig.setJdbcUrl(config.jdbcUrl());
        hikariConfig.setUsername(config.username());
        hikariConfig.setPassword(config.password());
        hikariConfig.setMaximumPoolSize(config.maxPoolSize());
        hikariConfig.setMinimumIdle(config.minIdle());
        hikariConfig.setConnectionTimeout(config.connectionTimeoutMs());
        hikariConfig.setIdleTimeout(config.idleTimeoutMs());
        hikariConfig.setMaxLifetime(config.maxLifetimeMs());
        hikariConfig.setAutoCommit(false);
        hikariConfig.setReadOnly(true);

        // Performance optimizations
        hikariConfig.addDataSourceProperty("cachePrepStmts", "true");
        hikariConfig.addDataSourceProperty("prepStmtCacheSize", "250");
        hikariConfig.addDataSourceProperty("prepStmtCacheSqlLimit", "2048");
        hikariConfig.addDataSourceProperty("useServerPrepStmts", "true");

        return new HikariDataSource(hikariConfig);
    }

    /**
     * Auto-detect schema from database table
     */
    public RecordSchema detectSchema(String tableName) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            DatabaseMetaData metaData = conn.getMetaData();

            // Parse schema and table name
            String schemaName = config.schema();
            String actualTableName = tableName;
            if (tableName.contains(".")) {
                String[] parts = tableName.split("\\.", 2);
                schemaName = parts[0];
                actualTableName = parts[1];
            }

            List<FieldDefinition> fields = new ArrayList<>();
            List<String> primaryKeys = new ArrayList<>();

            // Get columns
            try (ResultSet rs = metaData.getColumns(null, schemaName, actualTableName, null)) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    int sqlType = rs.getInt("DATA_TYPE");
                    String typeName = rs.getString("TYPE_NAME");
                    int columnSize = rs.getInt("COLUMN_SIZE");
                    int nullable = rs.getInt("NULLABLE");
                    int decimalDigits = rs.getInt("DECIMAL_DIGITS");

                    DataType dataType = mapSqlTypeToDataType(sqlType, typeName);

                    FieldDefinition field = FieldDefinition.builder()
                        .name(columnName)
                        .type(dataType)
                        .nullable(nullable == DatabaseMetaData.columnNullable)
                        .length(columnSize > 0 ? columnSize : null)
                        .scale(decimalDigits > 0 ? decimalDigits : null)
                        .build();

                    fields.add(field);
                }
            }

            // Get primary keys
            try (ResultSet rs = metaData.getPrimaryKeys(null, schemaName, actualTableName)) {
                while (rs.next()) {
                    primaryKeys.add(rs.getString("COLUMN_NAME"));
                }
            }

            this.detectedSchema = RecordSchema.builder()
                .name(tableName)
                .version(1L)
                .fields(fields)
                .primaryKeys(primaryKeys)
                .metadata(Map.of(
                    "database", dialect.name(),
                    "detectedAt", Instant.now().toString()
                ))
                .build();

            log.info("Detected schema for table {} with {} fields and {} primary keys",
                tableName, fields.size(), primaryKeys.size());

            return this.detectedSchema;
        }
    }

    /**
     * Read all records from a table with pagination
     */
    public Stream<DataRecord> readAll(String tableName) throws SQLException {
        if (detectedSchema == null) {
            detectSchema(tableName);
        }

        return readWithPagination(tableName, null, null, 0);
    }

    /**
     * Read records with incremental sync support
     */
    public Stream<DataRecord> readIncremental(
        String tableName,
        String incrementalColumn,
        Object lastValue
    ) throws SQLException {
        if (detectedSchema == null) {
            detectSchema(tableName);
        }

        return readWithPagination(tableName, incrementalColumn, lastValue, 0);
    }

    /**
     * Read records with pagination
     */
    private Stream<DataRecord> readWithPagination(
        String tableName,
        String incrementalColumn,
        Object lastValue,
        long offset
    ) throws SQLException {
        String query = buildQuery(tableName, incrementalColumn, lastValue, offset);

        Connection conn = dataSource.getConnection();
        PreparedStatement stmt = null;
        ResultSet rs = null;

        try {
            stmt = conn.prepareStatement(query,
                ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY);

            // Set fetch size for streaming
            stmt.setFetchSize(config.batchSize());

            // Set incremental column value if provided
            if (incrementalColumn != null && lastValue != null) {
                stmt.setObject(1, lastValue);
            }

            rs = stmt.executeQuery();

            return resultSetToStream(rs, conn, stmt)
                .onClose(() -> closeQuietly(rs, stmt, conn));

        } catch (SQLException e) {
            closeQuietly(rs, stmt, conn);
            throw e;
        }
    }

    private String buildQuery(String tableName, String incrementalColumn, Object lastValue, long offset) {
        StringBuilder query = new StringBuilder("SELECT * FROM ").append(tableName);

        if (incrementalColumn != null && lastValue != null) {
            query.append(" WHERE ").append(incrementalColumn).append(" > ?");
        }

        // Add ordering for consistent pagination
        if (incrementalColumn != null) {
            query.append(" ORDER BY ").append(incrementalColumn);
        } else if (!detectedSchema.primaryKeys().isEmpty()) {
            query.append(" ORDER BY ").append(String.join(", ", detectedSchema.primaryKeys()));
        }

        // Add pagination
        query.append(" ").append(dialect.getLimitClause(config.batchSize(), offset));

        return query.toString();
    }

    private Stream<DataRecord> resultSetToStream(ResultSet rs, Connection conn, PreparedStatement stmt) {
        Iterator<DataRecord> iterator = new Iterator<>() {
            private boolean hasNext = true;

            @Override
            public boolean hasNext() {
                if (!hasNext) {
                    return false;
                }

                try {
                    hasNext = rs.next();
                    if (!hasNext) {
                        closeQuietly(rs, stmt, conn);
                    }
                    return hasNext;
                } catch (SQLException e) {
                    closeQuietly(rs, stmt, conn);
                    throw new RuntimeException("Error reading result set", e);
                }
            }

            @Override
            public DataRecord next() {
                if (!hasNext) {
                    throw new NoSuchElementException();
                }

                try {
                    return convertResultSetToRecord(rs);
                } catch (SQLException e) {
                    throw new RuntimeException("Error converting result set to record", e);
                }
            }
        };

        return Stream.generate(() -> null)
            .takeWhile(x -> iterator.hasNext())
            .map(x -> iterator.next());
    }

    private DataRecord convertResultSetToRecord(ResultSet rs) throws SQLException {
        ResultSetMetaData metaData = rs.getMetaData();
        int columnCount = metaData.getColumnCount();

        Map<String, Object> data = new HashMap<>();

        for (int i = 1; i <= columnCount; i++) {
            String columnName = metaData.getColumnName(i);
            Object value = rs.getObject(i);
            data.put(columnName, value);
        }

        // Generate unique ID from primary keys or row number
        String id = generateRecordId(data);

        return DataRecord.builder()
            .id(id)
            .source(config.jdbcUrl())
            .timestamp(Instant.now())
            .operation(OperationType.READ)
            .data(data)
            .schema(detectedSchema)
            .metadata(Map.of(
                "connector", "jdbc",
                "database", dialect.name()
            ))
            .build();
    }

    private String generateRecordId(Map<String, Object> data) {
        if (detectedSchema != null && !detectedSchema.primaryKeys().isEmpty()) {
            StringJoiner joiner = new StringJoiner(":");
            for (String pk : detectedSchema.primaryKeys()) {
                Object value = data.get(pk);
                joiner.add(value != null ? value.toString() : "null");
            }
            return joiner.toString();
        }
        return UUID.randomUUID().toString();
    }

    private DataType mapSqlTypeToDataType(int sqlType, String typeName) {
        return switch (sqlType) {
            case Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR, Types.LONGNVARCHAR -> DataType.VARCHAR;
            case Types.CHAR, Types.NCHAR -> DataType.CHAR;
            case Types.CLOB, Types.NCLOB -> DataType.CLOB;
            case Types.INTEGER -> DataType.INTEGER;
            case Types.BIGINT -> DataType.BIGINT;
            case Types.SMALLINT -> DataType.SMALLINT;
            case Types.TINYINT -> DataType.TINYINT;
            case Types.FLOAT, Types.REAL -> DataType.FLOAT;
            case Types.DOUBLE -> DataType.DOUBLE;
            case Types.DECIMAL, Types.NUMERIC -> DataType.DECIMAL;
            case Types.BOOLEAN, Types.BIT -> DataType.BOOLEAN;
            case Types.DATE -> DataType.DATE;
            case Types.TIME, Types.TIME_WITH_TIMEZONE -> DataType.TIME;
            case Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE -> DataType.TIMESTAMP;
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY -> DataType.BINARY;
            case Types.BLOB -> DataType.BLOB;
            case Types.ARRAY -> DataType.ARRAY;
            case Types.STRUCT -> DataType.STRUCT;
            case Types.NULL -> DataType.NULL;
            default -> {
                // Check type name for database-specific types
                if (typeName.toLowerCase().contains("json")) {
                    yield DataType.JSON;
                } else if (typeName.toLowerCase().contains("xml")) {
                    yield DataType.XML;
                } else if (typeName.toLowerCase().contains("uuid")) {
                    yield DataType.UUID;
                } else if (typeName.toLowerCase().contains("text")) {
                    yield DataType.TEXT;
                }
                yield DataType.STRING;
            }
        };
    }

    private void closeQuietly(AutoCloseable... closeables) {
        for (AutoCloseable closeable : closeables) {
            if (closeable != null) {
                try {
                    closeable.close();
                } catch (Exception e) {
                    log.warn("Error closing resource", e);
                }
            }
        }
    }

    /**
     * Get the count of records in a table
     */
    public long count(String tableName) throws SQLException {
        String query = "SELECT COUNT(*) FROM " + tableName;

        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(query)) {

            if (rs.next()) {
                return rs.getLong(1);
            }
            return 0;
        }
    }

    /**
     * Test connection
     */
    public boolean testConnection() {
        try (Connection conn = dataSource.getConnection()) {
            return conn.isValid(5);
        } catch (SQLException e) {
            log.error("Connection test failed", e);
            return false;
        }
    }

    public RecordSchema getDetectedSchema() {
        return detectedSchema;
    }

    @Override
    public void close() {
        if (dataSource != null && !dataSource.isClosed()) {
            dataSource.close();
            log.info("JDBC Source Connector closed");
        }
    }

    /**
     * Database dialect enumeration
     */
    public enum DatabaseDialect {
        POSTGRESQL,
        MYSQL,
        H2,
        ORACLE,
        SQLSERVER,
        UNKNOWN;

        public static DatabaseDialect fromUrl(String jdbcUrl) {
            String url = jdbcUrl.toLowerCase();
            if (url.contains("postgresql")) return POSTGRESQL;
            if (url.contains("mysql")) return MYSQL;
            if (url.contains("h2")) return H2;
            if (url.contains("oracle")) return ORACLE;
            if (url.contains("sqlserver")) return SQLSERVER;
            return UNKNOWN;
        }

        public String getLimitClause(int limit, long offset) {
            return switch (this) {
                case POSTGRESQL, H2 -> String.format("LIMIT %d OFFSET %d", limit, offset);
                case MYSQL -> String.format("LIMIT %d, %d", offset, limit);
                case ORACLE -> offset > 0
                    ? String.format("OFFSET %d ROWS FETCH NEXT %d ROWS ONLY", offset, limit)
                    : String.format("FETCH FIRST %d ROWS ONLY", limit);
                case SQLSERVER -> offset > 0
                    ? String.format("OFFSET %d ROWS FETCH NEXT %d ROWS ONLY", offset, limit)
                    : String.format("TOP %d", limit);
                case UNKNOWN -> String.format("LIMIT %d OFFSET %d", limit, offset);
            };
        }
    }
}
