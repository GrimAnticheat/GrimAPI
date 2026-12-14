package ac.grim.grimac.internal.storage.backend.sql.v2.dialect;

import ac.grim.grimac.api.storage.codec.EncodeShape;
import ac.grim.grimac.api.storage.codec.MergeMode;
import ac.grim.grimac.api.storage.kind.IndexSpec;
import ac.grim.grimac.api.storage.registry.StoreId;
import ac.grim.grimac.internal.storage.backend.IndexCoverage;
import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Postgres-flavoured SQL fragment generator. Uses native {@code UUID}
 * type for UUID fields (so cursor seeks compare byte-for-byte without
 * encoding through {@code BYTEA}), {@code JSONB} for nested values
 * (Phase 6), and {@code ON CONFLICT (id) DO UPDATE} for atomic upserts.
 *
 * <p>{@code CREATE TABLE IF NOT EXISTS} + {@code CREATE INDEX IF NOT EXISTS}
 * are both natively supported on Postgres — no exotic shenanigans
 * required (unlike MySQL, where {@code IF NOT EXISTS} on indexes is a
 * MariaDB extension).
 */
@ApiStatus.Internal
public final class PostgresDialect implements SqlDialect {

    @Override public @NotNull String name() { return "postgres"; }

    @Override public @NotNull String kvValueColumnType() { return "BYTEA"; }

    @Override
    public @NotNull String createTableSql(@NotNull String tableName, @NotNull EncodeShape shape) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE IF NOT EXISTS ").append(quoteId(tableName)).append(" (\n");
        boolean first = true;
        for (EncodeShape.FieldDef f : shape.fields()) {
            if (!first) sb.append(",\n");
            sb.append("    ").append(quoteId(f.name())).append(' ').append(columnTypeSql(f));
            if (f.name().equals(shape.idField())) {
                sb.append(" PRIMARY KEY");
            }
            first = false;
        }
        sb.append("\n)");
        return sb.toString();
    }

    /** duplicate_table: the relation (here, the index) already exists. */
    @Override public boolean isDuplicateIndex(@NotNull SQLException e) {
        return "42P07".equals(e.getSQLState());
    }

    @Override
    public @NotNull String createIndexSql(@NotNull String tableName, @NotNull IndexSpec spec) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE ");
        if (spec.unique()) sb.append("UNIQUE ");
        // Postgres index names are SCHEMA-global, not table-local like
        // Mongo. CREATE INDEX IF NOT EXISTS "by_name" on a second
        // table with the same spec name would silently no-op. Prefix
        // the name with the table to scope it; trim to Postgres'
        // 63-character NAMEDATALEN cap if the combined string overflows.
        String physical = physicalIndexName(tableName, spec.name());
        sb.append("INDEX IF NOT EXISTS ").append(quoteId(physical));
        sb.append(" ON ").append(quoteId(tableName)).append(" (");
        boolean first = true;
        for (int i = 0; i < spec.fields().size(); i++) {
            String f = spec.fields().get(i);
            if (!first) sb.append(", ");
            boolean desc = f.startsWith("-");
            String name = desc ? f.substring(1) : f;
            // For a caseInsensitivePrefix index, wrap the LEADING column
            // (the prefix-scan target) in LOWER() so this is a functional
            // index. SqlEntityAdapter.prefixIndex routes queries through
            // LOWER(col) LIKE LOWER(prefix) || '%' so the planner uses
            // this index. Trailing columns of a compound index keep
            // their natural form.
            if (i == 0 && spec.caseInsensitivePrefix()) {
                sb.append("LOWER(").append(quoteId(name)).append(')');
            } else {
                sb.append(quoteId(name));
            }
            if (desc) sb.append(" DESC");
            first = false;
        }
        sb.append(')');
        return sb.toString();
    }

    /**
     * Combine {@code tableName + "_" + indexName} and truncate to
     * Postgres' 63-character {@code NAMEDATALEN} default. Truncation
     * keeps the leading characters of the index name (so the prefix
     * is preserved); collisions after truncation are accepted as a
     * known limitation — operators with very long table names should
     * pick shorter index names.
     */
    /**
     * Under any collation but "C", a B-tree on {@code LOWER(col)} cannot bound {@code LIKE 'prefix%'}: the planner
     * walks the whole index (or the table) filtering every name, so a prefix with few matches reads them all. The
     * same expression with {@code text_pattern_ops} compares bytewise and turns the prefix into an index range;
     * the main index stays for ordering and cursors.
     */
    @Override
    public @Nullable String prefixPatternIndexSql(@NotNull String tableName, @NotNull IndexSpec spec) {
        if (!spec.caseInsensitivePrefix()) return null;
        String column = spec.fields().get(0);
        if (column.startsWith("-")) column = column.substring(1);
        return "CREATE INDEX IF NOT EXISTS " + quoteId(physicalIndexName(tableName, spec.name() + "_prefix"))
            + " ON " + quoteId(tableName) + " (LOWER(" + quoteId(column) + ") text_pattern_ops)";
    }

    @Override
    public @NotNull String physicalIndexName(@NotNull String tableName, @NotNull String indexName) {
        return qualifiedIndexName(tableName, indexName);
    }

    static @NotNull String qualifiedIndexName(@NotNull String tableName, @NotNull String indexName) {
        return StoreId.boundedIdentifier(tableName + "_" + indexName, 63);
    }

    @Override
    public @NotNull String columnTypeSql(@NotNull EncodeShape.FieldDef field) {
        Class<?> t = field.javaType();
        String base;
        if (t == long.class || t == Long.class)               base = "BIGINT";
        else if (t == int.class || t == Integer.class)        base = "INTEGER";
        else if (t == double.class || t == Double.class)      base = "DOUBLE PRECISION";
        else if (t == float.class || t == Float.class)        base = "REAL";
        else if (t == boolean.class || t == Boolean.class)    base = "BOOLEAN";
        else if (t == String.class)                           base = "TEXT";
        else if (t == UUID.class)                             base = "UUID";
        else if (t == byte[].class)                           base = "BYTEA";
        else if (t.isEnum())                                  base = "INTEGER";
        else throw new IllegalArgumentException(
            "PostgresDialect: unsupported field type " + t.getName() + " on " + field.name());
        // Nullability: primitive types are never null; reference types
        // respect the @Nullable annotation captured in the FieldDef.
        boolean primitive = t.isPrimitive();
        return primitive || !field.nullable() ? base + " NOT NULL" : base;
    }

    /**
     * V1 stored UUIDs as 16 big-endian bytes. Hex encoding preserves every bit and PostgreSQL
     * accepts the resulting 32 digits as a UUID. One ALTER keeps indexes, constraints and nulls,
     * and rolls back every conversion if even one stored value has the wrong length.
     */
    @Override
    public @Nullable String uuidUpgradeSql(String table, EncodeShape shape, Map<String, String> columns) {
        List<String> changes = new ArrayList<>();
        for (EncodeShape.FieldDef field : shape.fields()) {
            if (field.javaType() != UUID.class || !"bytea".equalsIgnoreCase(columns.get(field.name()))) continue;
            String column = quoteId(field.name());
            changes.add("ALTER COLUMN " + column + " TYPE UUID USING encode(" + column + ", 'hex')::uuid");
        }
        return changes.isEmpty() ? null : "ALTER TABLE " + quoteId(table) + " " + String.join(", ", changes);
    }

    @Override
    public @NotNull List<String> convertColumnToBinarySql(@NotNull String tableName,
                                                          @NotNull EncodeShape.FieldDef field,
                                                          @NotNull String actualTypeName) {
        if (field.javaType() != byte[].class || isBinaryColumnType(actualTypeName)) {
            return List.of();
        }
        String column = quoteId(field.name());
        return List.of("ALTER TABLE " + quoteId(tableName)
            + " ALTER COLUMN " + column + " TYPE BYTEA USING convert_to(" + column + ", 'UTF8')");
    }

    /**
     * Reads {@code pg_index} for the table that {@code tableName} resolves to on the
     * search path. Only valid B-tree indexes without a predicate are usable, and only when
     * every key column uses the column's own collation and its type's default operator class:
     * an index built {@code COLLATE "C"} or with {@code text_pattern_ops} orders text
     * differently from the default index it would replace. An expression key column has no name.
     */
    @Override
    public @NotNull List<IndexCoverage.Existing> existingIndexes(@NotNull Connection connection,
                                                                 @NotNull String tableName) throws SQLException {
        String sql = "SELECT i.relname, ix.indisunique, ix.indisvalid AND ix.indisready, ix.indpred IS NOT NULL,"
            + " am.amname, a.attname, (ix.indoption[k.n - 1]::int & 1) = 1,"
            + " ix.indcollation[k.n - 1] = coalesce(a.attcollation, 0) AND coalesce(oc.opcdefault, false)"
            + " FROM pg_index ix"
            + " JOIN pg_class i ON i.oid = ix.indexrelid"
            + " JOIN pg_am am ON am.oid = i.relam"
            + " CROSS JOIN LATERAL generate_series(1, ix.indnkeyatts) AS k(n)"
            + " LEFT JOIN pg_attribute a ON a.attrelid = ix.indrelid AND a.attnum = ix.indkey[k.n - 1]"
            + " LEFT JOIN pg_opclass oc ON oc.oid = ix.indclass[k.n - 1]"
            + " WHERE ix.indrelid = to_regclass(?)"
            + " ORDER BY i.relname, k.n";
        Map<String, Boolean> unique = new LinkedHashMap<>();
        Map<String, Boolean> usable = new LinkedHashMap<>();
        Map<String, List<IndexCoverage.Column>> keys = new LinkedHashMap<>();
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, quoteId(tableName));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String index = rs.getString(1);
                    unique.put(index, rs.getBoolean(2));
                    boolean column = rs.getBoolean(3) && !rs.getBoolean(4) && "btree".equals(rs.getString(5))
                        && rs.getBoolean(8);
                    usable.merge(index, column, Boolean::logicalAnd);
                    keys.computeIfAbsent(index, ignored -> new ArrayList<>())
                        .add(new IndexCoverage.Column(rs.getString(6), rs.getBoolean(7)));
                }
            }
        }
        List<IndexCoverage.Existing> out = new ArrayList<>(keys.size());
        keys.forEach((index, columns) ->
            out.add(new IndexCoverage.Existing(index, unique.get(index), usable.get(index), columns)));
        return out;
    }

    @Override
    public @NotNull String quoteIdentifier(@NotNull String name) {
        return quoteId(name);
    }

    @Override
    public @NotNull String upsertSql(@NotNull String tableName, @NotNull EncodeShape shape) {
        StringBuilder sb = new StringBuilder();
        sb.append("INSERT INTO ").append(quoteId(tableName)).append(" (");
        boolean first = true;
        for (EncodeShape.FieldDef f : shape.fields()) {
            if (!first) sb.append(", ");
            sb.append(quoteId(f.name()));
            first = false;
        }
        sb.append(") VALUES (");
        for (int i = 0; i < shape.fields().size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append('?');
        }
        sb.append(") ON CONFLICT (").append(quoteId(shape.idField())).append(") DO UPDATE SET ");
        first = true;
        String tableQuoted = quoteId(tableName);
        for (EncodeShape.FieldDef f : shape.fields()) {
            if (f.name().equals(shape.idField())) continue; // id is immutable
            // INSERT_ONLY: omit from SET so the existing value is kept
            // on conflict. The id-column case below already handles the
            // first-insert case (EXCLUDED set during INSERT phase before
            // ON CONFLICT short-circuits to DO UPDATE).
            if (f.mergeMode() == MergeMode.INSERT_ONLY) continue;
            if (!first) sb.append(", ");
            String col = quoteId(f.name());
            String existing = tableQuoted + "." + col;   // pre-update value
            String incoming = "EXCLUDED." + col;          // VALUES row
            switch (f.mergeMode()) {
                case OVERWRITE -> sb.append(col).append(" = ").append(incoming);
                case PRESERVE_ON_NON_NULL -> sb.append(col)
                    .append(" = COALESCE(").append(existing).append(", ").append(incoming).append(')');
                case PRESERVE_ON_NON_SENTINEL -> {
                    // CASE WHEN existing IS NULL OR existing = <sentinel>
                    //   THEN incoming ELSE existing END
                    // The sentinel value is a compile-time long
                    // constant from @Sentinel; embedded inline so the
                    // statement parameter count stays stable per shape
                    // (the SqlEntityHandler binds shape.fields() count
                    // params, no extra slot for sentinel).
                    sb.append(col).append(" = CASE WHEN ").append(existing)
                      .append(" IS NULL OR ").append(existing).append(" = ").append(f.sentinelValue())
                      .append(" THEN ").append(incoming).append(" ELSE ").append(existing).append(" END");
                }
                case MAX -> sb.append(col)
                    .append(" = GREATEST(").append(existing).append(", ").append(incoming).append(')');
                case MIN -> sb.append(col)
                    .append(" = LEAST(").append(existing).append(", ").append(incoming).append(')');
                case INSERT_ONLY -> { /* unreachable — skipped above */ }
            }
            first = false;
        }
        // If every non-id column is INSERT_ONLY, the SET clause would
        // be empty. Use DO NOTHING in that degenerate case so the
        // statement stays valid.
        if (first) {
            // Trim trailing "DO UPDATE SET " and replace with DO NOTHING.
            int set = sb.lastIndexOf(" DO UPDATE SET ");
            sb.setLength(set);
            sb.append(" DO NOTHING");
        }
        return sb.toString();
    }

    /**
     * Postgres identifier quoting — wrap in double quotes, escape any
     * embedded double quote by doubling. Used for table and column
     * names so reserved words ({@code user}, {@code order}, etc.)
     * round-trip cleanly through DDL.
     */
    @Override public boolean supportsReturning() { return true; }

    static @NotNull String quoteId(@NotNull String name) {
        StringBuilder sb = new StringBuilder(name.length() + 2);
        sb.append('"');
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c == '"') sb.append('"').append('"');
            else sb.append(c);
        }
        sb.append('"');
        return sb.toString();
    }
}
