package ac.grim.grimac.internal.storage.backend.sql.v2;

import org.jetbrains.annotations.ApiStatus;
import org.jetbrains.annotations.NotNull;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * The pool's connections carry a read timeout, which bounds a query: a statement the database has not answered
 * within it is given up on. A schema change is not a query. Building an index on a table takes as long as the table
 * is big, and one cut off at the read timeout is reported as failed and tried again at the next start, while the
 * database may well go on building it. The connection a store's schema is brought up to date on waits for as long
 * as its statements take.
 */
@ApiStatus.Internal
final class SchemaConnections {

    private SchemaConnections() {}

    /**
     * Takes the read timeout off a connection borrowed from the pool, for the schema statements about to run on it.
     * The pool puts the timeout back when the connection is returned.
     */
    static void waitForever(@NotNull Connection connection) {
        try {
            // In the calling thread: the drivers change the socket's timeout in the task they are handed
            connection.setNetworkTimeout(Runnable::run, 0);
        } catch (SQLException | UnsupportedOperationException | AbstractMethodError e) {
            // A driver with no network between it and the database (SQLite) has no read timeout to take off
        }
    }
}
