package com.syncmaster.schema;

import com.syncmaster.model.DataType;
import org.springframework.stereotype.Component;

import java.sql.JDBCType;
import java.util.Map;

/**
 * Maps data types across different systems
 */
@Component
public class TypeMapper {

    /**
     * Map JDBC type to DataType
     */
    public DataType fromJdbcType(int jdbcType) {
        return fromJdbcType(JDBCType.valueOf(jdbcType));
    }

    /**
     * Map JDBC type to DataType
     */
    public DataType fromJdbcType(JDBCType jdbcType) {
        return switch (jdbcType) {
            case CHAR, VARCHAR, LONGVARCHAR, NCHAR, NVARCHAR, LONGNVARCHAR -> DataType.STRING;
            case CLOB, NCLOB -> DataType.CLOB;
            case BIT, BOOLEAN -> DataType.BOOLEAN;
            case TINYINT -> DataType.TINYINT;
            case SMALLINT -> DataType.SMALLINT;
            case INTEGER -> DataType.INTEGER;
            case BIGINT -> DataType.BIGINT;
            case REAL, FLOAT -> DataType.FLOAT;
            case DOUBLE -> DataType.DOUBLE;
            case NUMERIC, DECIMAL -> DataType.DECIMAL;
            case DATE -> DataType.DATE;
            case TIME, TIME_WITH_TIMEZONE -> DataType.TIME;
            case TIMESTAMP, TIMESTAMP_WITH_TIMEZONE -> DataType.TIMESTAMP;
            case BINARY, VARBINARY, LONGVARBINARY -> DataType.BINARY;
            case BLOB -> DataType.BLOB;
            case ARRAY -> DataType.ARRAY;
            case STRUCT -> DataType.STRUCT;
            case NULL -> DataType.NULL;
            default -> DataType.STRING;
        };
    }

    /**
     * Map DataType to JDBC type
     */
    public JDBCType toJdbcType(DataType dataType) {
        return switch (dataType) {
            case STRING, TEXT, VARCHAR, CHAR -> JDBCType.VARCHAR;
            case CLOB -> JDBCType.CLOB;
            case BOOLEAN -> JDBCType.BOOLEAN;
            case BYTE, TINYINT -> JDBCType.TINYINT;
            case SHORT, SMALLINT -> JDBCType.SMALLINT;
            case INTEGER -> JDBCType.INTEGER;
            case LONG, BIGINT -> JDBCType.BIGINT;
            case FLOAT -> JDBCType.FLOAT;
            case DOUBLE -> JDBCType.DOUBLE;
            case DECIMAL, NUMERIC -> JDBCType.DECIMAL;
            case DATE -> JDBCType.DATE;
            case TIME -> JDBCType.TIME;
            case TIMESTAMP, DATETIME, TIMESTAMP_WITH_TIMEZONE -> JDBCType.TIMESTAMP;
            case BINARY, VARBINARY, BYTES -> JDBCType.VARBINARY;
            case BLOB -> JDBCType.BLOB;
            case ARRAY, LIST -> JDBCType.ARRAY;
            case MAP, STRUCT, JSON -> JDBCType.STRUCT;
            case UUID -> JDBCType.VARCHAR;
            case NULL -> JDBCType.NULL;
            default -> JDBCType.VARCHAR;
        };
    }

    /**
     * Map DataType to PostgreSQL type name
     */
    public String toPostgreSQLType(DataType dataType) {
        return switch (dataType) {
            case STRING, TEXT, VARCHAR -> "VARCHAR";
            case CHAR -> "CHAR";
            case CLOB -> "TEXT";
            case BOOLEAN -> "BOOLEAN";
            case BYTE, TINYINT -> "SMALLINT";
            case SHORT, SMALLINT -> "SMALLINT";
            case INTEGER -> "INTEGER";
            case LONG, BIGINT -> "BIGINT";
            case FLOAT -> "REAL";
            case DOUBLE -> "DOUBLE PRECISION";
            case DECIMAL, NUMERIC -> "NUMERIC";
            case DATE -> "DATE";
            case TIME -> "TIME";
            case TIMESTAMP, DATETIME -> "TIMESTAMP";
            case TIMESTAMP_WITH_TIMEZONE -> "TIMESTAMP WITH TIME ZONE";
            case BINARY, VARBINARY, BYTES, BLOB -> "BYTEA";
            case UUID -> "UUID";
            case JSON -> "JSONB";
            case ARRAY, LIST -> "ARRAY";
            default -> "TEXT";
        };
    }

    /**
     * Map DataType to MySQL type name
     */
    public String toMySQLType(DataType dataType) {
        return switch (dataType) {
            case STRING, VARCHAR -> "VARCHAR";
            case TEXT, CLOB -> "TEXT";
            case CHAR -> "CHAR";
            case BOOLEAN -> "BOOLEAN";
            case BYTE, TINYINT -> "TINYINT";
            case SHORT, SMALLINT -> "SMALLINT";
            case INTEGER -> "INT";
            case LONG, BIGINT -> "BIGINT";
            case FLOAT -> "FLOAT";
            case DOUBLE -> "DOUBLE";
            case DECIMAL, NUMERIC -> "DECIMAL";
            case DATE -> "DATE";
            case TIME -> "TIME";
            case TIMESTAMP, DATETIME, TIMESTAMP_WITH_TIMEZONE -> "DATETIME";
            case BINARY, VARBINARY, BYTES -> "VARBINARY";
            case BLOB -> "BLOB";
            case JSON -> "JSON";
            case UUID -> "VARCHAR(36)";
            default -> "TEXT";
        };
    }

    /**
     * Get Java class for DataType
     */
    public Class<?> toJavaClass(DataType dataType) {
        return switch (dataType) {
            case STRING, TEXT, VARCHAR, CHAR, CLOB -> String.class;
            case BOOLEAN -> Boolean.class;
            case BYTE, TINYINT -> Byte.class;
            case SHORT, SMALLINT -> Short.class;
            case INTEGER -> Integer.class;
            case LONG, BIGINT -> Long.class;
            case FLOAT -> Float.class;
            case DOUBLE -> Double.class;
            case DECIMAL, NUMERIC -> java.math.BigDecimal.class;
            case DATE -> java.time.LocalDate.class;
            case TIME -> java.time.LocalTime.class;
            case TIMESTAMP, DATETIME -> java.time.Instant.class;
            case TIMESTAMP_WITH_TIMEZONE -> java.time.OffsetDateTime.class;
            case BINARY, VARBINARY, BYTES, BLOB -> byte[].class;
            case UUID -> java.util.UUID.class;
            case ARRAY, LIST -> java.util.List.class;
            case MAP, STRUCT, JSON -> java.util.Map.class;
            default -> Object.class;
        };
    }
}
