package com.syncmaster.model;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

/**
 * Test suite for RecordSchema
 */
class RecordSchemaTest {

    @Test
    void shouldCreateSchemaWithBuilder() {
        RecordSchema schema = RecordSchema.builder()
            .name("users")
            .version(1L)
            .field(FieldDefinition.builder()
                .name("id")
                .type(DataType.LONG)
                .nullable(false)
                .build())
            .field(FieldDefinition.builder()
                .name("name")
                .type(DataType.STRING)
                .length(255)
                .nullable(false)
                .build())
            .primaryKey("id")
            .metadata("table", "users")
            .build();

        assertThat(schema.name()).isEqualTo("users");
        assertThat(schema.version()).isEqualTo(1L);
        assertThat(schema.fields()).hasSize(2);
        assertThat(schema.primaryKeys()).containsExactly("id");
    }

    @Test
    void shouldCheckFieldExistence() {
        RecordSchema schema = RecordSchema.builder()
            .name("test")
            .field(FieldDefinition.builder()
                .name("field1")
                .type(DataType.STRING)
                .build())
            .build();

        assertThat(schema.hasField("field1")).isTrue();
        assertThat(schema.hasField("field2")).isFalse();
    }

    @Test
    void shouldGetFieldByName() {
        FieldDefinition field = FieldDefinition.builder()
            .name("name")
            .type(DataType.STRING)
            .length(100)
            .build();

        RecordSchema schema = RecordSchema.builder()
            .name("test")
            .field(field)
            .build();

        assertThat(schema.getField("name")).isPresent();
        assertThat(schema.getField("name").get().length()).isEqualTo(100);
        assertThat(schema.getField("unknown")).isEmpty();
    }

    @Test
    void shouldCheckSchemaCompatibility() {
        RecordSchema schema1 = RecordSchema.builder()
            .name("test")
            .field(FieldDefinition.builder()
                .name("id")
                .type(DataType.LONG)
                .build())
            .field(FieldDefinition.builder()
                .name("name")
                .type(DataType.STRING)
                .build())
            .build();

        RecordSchema schema2 = RecordSchema.builder()
            .name("test")
            .field(FieldDefinition.builder()
                .name("id")
                .type(DataType.LONG)
                .build())
            .field(FieldDefinition.builder()
                .name("name")
                .type(DataType.STRING)
                .build())
            .field(FieldDefinition.builder()
                .name("email")
                .type(DataType.STRING)
                .build())
            .build();

        assertThat(schema1.isCompatibleWith(schema2)).isTrue();
        assertThat(schema2.isCompatibleWith(schema1)).isFalse();
    }

    @Test
    void shouldDetectSchemaDifferences() {
        RecordSchema oldSchema = RecordSchema.builder()
            .name("test")
            .field(FieldDefinition.builder()
                .name("id")
                .type(DataType.LONG)
                .build())
            .field(FieldDefinition.builder()
                .name("name")
                .type(DataType.STRING)
                .build())
            .build();

        RecordSchema newSchema = RecordSchema.builder()
            .name("test")
            .field(FieldDefinition.builder()
                .name("id")
                .type(DataType.LONG)
                .build())
            .field(FieldDefinition.builder()
                .name("email")
                .type(DataType.STRING)
                .build())
            .build();

        RecordSchema.SchemaDiff diff = newSchema.diff(oldSchema);

        assertThat(diff.hasChanges()).isTrue();
        assertThat(diff.addedFields()).containsExactly("email");
        assertThat(diff.removedFields()).containsExactly("name");
        assertThat(diff.isBreakingChange()).isTrue();
    }

    @Test
    void shouldGetAllFieldNames() {
        RecordSchema schema = RecordSchema.builder()
            .name("test")
            .field(FieldDefinition.builder().name("id").type(DataType.LONG).build())
            .field(FieldDefinition.builder().name("name").type(DataType.STRING).build())
            .field(FieldDefinition.builder().name("age").type(DataType.INTEGER).build())
            .build();

        assertThat(schema.getFieldNames()).containsExactlyInAnyOrder("id", "name", "age");
    }
}
