package ac.grim.grimac.internal.storage.backend.sql.v2;

import ac.grim.grimac.internal.storage.core.WriteGuard;
import org.jetbrains.annotations.ApiStatus;

import java.sql.Connection;
import java.sql.SQLException;

/** Use as a resource so rollback or reset failures are suppressed on the original write failure. */
@ApiStatus.Internal
public final class SqlTransaction implements AutoCloseable {
    private final Connection connection;
    private final boolean autoCommit;
    private boolean committed;

    public SqlTransaction(Connection connection) throws SQLException {
        this.connection = connection;
        autoCommit = connection.getAutoCommit();
        if (autoCommit) connection.setAutoCommit(false);
    }

    public void commit() throws SQLException {
        WriteGuard.verify();
        connection.commit();
        committed = true;
    }

    @Override
    public void close() throws SQLException {
        // Enabling auto-commit after a failed rollback could commit a partial batch.
        if (!committed) connection.rollback();
        if (autoCommit) connection.setAutoCommit(true);
    }
}
