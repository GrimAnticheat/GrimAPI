package ac.grim.grimac.internal.storage.backend.sql.v2;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.codec.EncodeShape;
import ac.grim.grimac.internal.storage.backend.sql.v2.dialect.SqlDialect;
import ac.grim.grimac.internal.storage.core.WriteGuard;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.logging.Logger;

/** Shared schema evolution for SQL entities and event streams. */
final class SqlColumns {
    private SqlColumns() {}

    /**
     * Resolve the table in exactly the schema that the subsequent DDL and queries will use.
     * DatabaseMetaData.getColumns with a null schema can mix identically named tables from
     * unrelated schemas, and treats underscores in a table name as wildcards.
     */
    static Map<String, String> types(Connection connection, SqlDialect dialect, String table) throws SQLException {
        Map<String, String> columns = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        try (Statement query = connection.createStatement();
             ResultSet rows = query.executeQuery("SELECT * FROM " + dialect.quoteIdentifier(table) + " WHERE 1=0")) {
            ResultSetMetaData meta = rows.getMetaData();
            for (int i = 1; i <= meta.getColumnCount(); i++) {
                columns.put(meta.getColumnName(i), meta.getColumnTypeName(i));
            }
        }
        return columns;
    }

    static void upgrade(Statement statement, SqlDialect dialect, String table, EncodeShape shape, Logger logger)
            throws SQLException, BackendException {
        Connection connection = statement.getConnection();
        Map<String, String> existing = types(connection, dialect, table);
        // Reject unsupported primary keys before changing any other columns. SQLite has its own
        // transactional UUID rebuild. Older server databases can be upgraded with the V1 migrator.
        for (EncodeShape.FieldDef field : shape.fields()) {
            if (field.javaType() != UUID.class || dialect.rebuildsUuidIdColumns()) continue;
            String type = existing.get(field.name());
            if (type == null || dialect.isBinaryColumnType(type)
                    || ("postgres".equals(dialect.name()) && "uuid".equalsIgnoreCase(type))) continue;
            String target = "postgres".equals(dialect.name()) ? "PostgreSQL schema v8" : "MySQL/MariaDB schema v9";
            throw new BackendException("Cannot open " + table + "." + field.name() + " with type " + type
                + " as a UUID. Back up the database. For numeric violation IDs, run the previous backend's "
                + target + " migration before restarting.");
        }

        String upgrade = dialect.uuidUpgradeSql(table, shape, existing);
        if (upgrade != null) {
            try {
                WriteGuard.verify();
                statement.executeUpdate(upgrade);
            } catch (SQLException failure) {
                // A concurrent startup may have converted the columns after our inspection.
                Map<String, String> current = types(connection, dialect, table);
                for (EncodeShape.FieldDef field : shape.fields()) {
                    if (field.javaType() == UUID.class && existing.containsKey(field.name())
                            && !"uuid".equalsIgnoreCase(current.get(field.name()))) throw failure;
                }
            }
        }
        for (EncodeShape.FieldDef field : shape.fields()) {
            String type = existing.get(field.name());
            if (type == null) {
                // Old records have no value for new fields.
                String alter = "ALTER TABLE " + dialect.quoteIdentifier(table)
                    + " ADD COLUMN " + dialect.quoteIdentifier(field.name())
                    + " " + dialect.columnTypeSql(field).replace(" NOT NULL", "");
                logger.info(() -> "[v2-ensureStore] adding missing column: " + alter);
                try {
                    WriteGuard.verify();
                    statement.executeUpdate(alter);
                } catch (SQLException failure) {
                    if (!types(connection, dialect, table).containsKey(field.name())) throw failure;
                }
                continue;
            }
            for (String alter : dialect.convertColumnToBinarySql(table, field, type)) {
                logger.info(() -> "[v2-ensureStore] converting column to binary: " + alter);
                try {
                    WriteGuard.verify();
                    statement.executeUpdate(alter);
                } catch (SQLException failure) {
                    String refreshed = types(connection, dialect, table).get(field.name());
                    if (refreshed == null || !dialect.isBinaryColumnType(refreshed)) throw failure;
                }
            }
        }
    }
}
