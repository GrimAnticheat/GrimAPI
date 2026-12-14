package ac.grim.grimac.internal.storage.core;

import ac.grim.grimac.api.storage.backend.BackendException;
import ac.grim.grimac.api.storage.backend.StorageEventHandler;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.event.ViolationEvent;
import ac.grim.grimac.api.storage.instance.ServerOwnershipGate;
import ac.grim.grimac.internal.storage.backend.SqlTestDatabases;
import ac.grim.grimac.internal.storage.util.UuidV7;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class BufferedWriteHandlerTest {
    @Test
    void revokedBatchIsDiscardedAndBadFinalRowCannotStrandAValidRow(@TempDir Path temp) throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.sqlite(temp, "lease.db")) {
            var stream = BuiltinStores.VIOLATIONS;
            var id = BuiltinStores.VIOLATIONS_ID;
            var adapter = db.backend().adapterFor(stream.kind()).orElseThrow();
            adapter.ensureStore(id, stream.kind());
            StorageEventHandler<ViolationEvent> writer = adapter.writeHandler(id, stream.kind(), stream);
            BufferedWriteHandler<?, ?> buffered = (BufferedWriteHandler<?, ?>) writer;
            ServerOwnershipGate gate = new ServerOwnershipGate(true);
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0);
            UUID player = UUID.randomUUID();
            UUID session = UUID.randomUUID();
            buffered.changeLease(gate, gate.activeLeaseGeneration());
            ViolationEvent event = new ViolationEvent().sessionId(session).playerUuid(player).occurredEpochMs(1);
            writer.onEvent(event.id(UuidV7.next()), 0, false);
            writer.onEvent(event.id(UuidV7.next()), 1, false);
            gate.close("lost");
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 0);
            assertEquals(2, buffered.rejectSlot(gate, true));
            assertEquals(0, buffered.changeLease(gate, gate.activeLeaseGeneration()));
            writer.onEvent(event.id(UuidV7.next()), 2, true);
            assertEquals(1L, adapter.execute(id, stream.kind(), stream.count("player_uuid", player)));

            writer.onEvent(event.id(UuidV7.next()), 3, false);
            assertThrows(BackendException.class, () -> writer.onEvent(new ViolationEvent(), 4, true));
            assertEquals(2L, adapter.execute(id, stream.kind(), stream.count("player_uuid", player)));
        }
    }
}
