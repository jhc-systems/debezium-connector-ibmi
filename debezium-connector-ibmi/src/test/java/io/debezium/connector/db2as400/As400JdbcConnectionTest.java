/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.db2as400;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.util.List;

import org.junit.jupiter.api.Test;

import io.debezium.pipeline.source.snapshot.incremental.DefaultChunkQueryBuilder;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;

public class As400JdbcConnectionTest {

    @Test
    public void nullableChunkBoundariesUseNullsLastOrdering() {
        final As400JdbcConnection connection = mock(As400JdbcConnection.class, CALLS_REAL_METHODS);
        doReturn("\"KEY\"").when(connection).quoteIdentifier("KEY");
        final DefaultChunkQueryBuilder<TableId> builder = new DefaultChunkQueryBuilder<>(
                mock(RelationalDatabaseConnectorConfig.class), connection);
        final List<Column> columns = List.of(Column.editor().name("KEY").optional(true).create());

        final StringBuilder nonNullBoundary = new StringBuilder();
        builder.addLowerBound(columns, new Object[]{ 42 }, nonNullBoundary, true);
        assertThat(nonNullBoundary.toString()).isEqualTo("((\"KEY\" >= ? OR \"KEY\" IS NULL))");

        final StringBuilder nullBoundary = new StringBuilder();
        builder.addLowerBound(columns, new Object[]{ null }, nullBoundary, false);
        assertThat(nullBoundary.toString()).isEqualTo("(1 = 0)");
    }
}