package ac.grim.grimac.internal.storage.backend;

import ac.grim.grimac.api.storage.backend.Backend;
import ac.grim.grimac.api.storage.backend.KindAdapter;
import ac.grim.grimac.api.storage.category.BuiltinStores;
import ac.grim.grimac.api.storage.category.Capability;
import ac.grim.grimac.api.storage.codec.Codec;
import ac.grim.grimac.api.storage.kind.Counter;
import ac.grim.grimac.api.storage.kind.ops.CounterOps;
import ac.grim.grimac.api.storage.registry.StoreId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class SqlCounterKeyTest {
    private enum Color { RED, BLUE }

    @Test void sqlite(@TempDir Path temp) throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.sqlite(temp, "counters.db")) {
            exercise(db.backend(), UUID.class, UUID.randomUUID(), UUID.randomUUID());
        }
    }

    @Test void sqliteEnum(@TempDir Path temp) throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.sqlite(temp, "enum.db")) {
            exercise(db.backend(), Color.class, Color.BLUE, Color.RED);
            exercise(db.backend(), byte[].class, new byte[]{0, -1}, new byte[]{0, -1, 0});
        }
    }

    @Test void postgres() throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.postgres()) {
            exercise(db.backend(), UUID.class, UUID.randomUUID(), UUID.randomUUID());
            exercise(db.backend(), Color.class, Color.BLUE, Color.RED);
            exercise(db.backend(), byte[].class, new byte[]{0, -1}, new byte[]{0, -1, 0});
        }
    }

    @Test void mysql() throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.mysql()) {
            exercise(db.backend(), UUID.class, UUID.randomUUID(), UUID.randomUUID());
            exercise(db.backend(), Color.class, Color.BLUE, Color.RED);
            exercise(db.backend(), byte[].class, new byte[]{0, -1}, new byte[]{0, -1, 0});
        }
    }

    @Test void capabilities(@TempDir Path temp) throws Exception {
        try (SqlTestDatabases.Target db = SqlTestDatabases.sqlite(temp, "caps.db")) {
            assertTrue(db.backend().capabilities().contains(Capability.EVENT_STREAM_RANGE_BY_TIME));
            assertTrue(db.backend().adapterFor(BuiltinStores.VIOLATIONS.kind()).orElseThrow()
                    .subcapabilities().contains(Capability.EVENT_STREAM_RANGE_BY_TIME));
        }
    }

    @SuppressWarnings("unchecked")
    private <K> void exercise(Backend backend, Class<K> type, K saved, K absent) throws Exception {
        StoreId store = StoreId.grim(SqlTestDatabases.uniqueTable("typed_counter"));
        Counter<K> kind = Counter.<K>builder().name("counts").key(type, mock(Codec.class)).build();
        KindAdapter<Counter<K>> adapter = backend.adapterFor(kind).orElseThrow();
        adapter.ensureStore(store, kind);
        try {
            adapter.execute(store, kind, new CounterOps.IncrementByOp<>(BuiltinStores.SETTINGS, saved, 4));
            assertEquals(4L, adapter.execute(store, kind, new CounterOps.GetOp<>(BuiltinStores.SETTINGS, saved)));
            assertEquals(Map.of(saved, 4L, absent, 0L), adapter.execute(store, kind,
                    new CounterOps.GetManyOp<>(BuiltinStores.SETTINGS, List.of(saved, absent))));
        } finally {
            adapter.dropStore(store, kind);
        }
    }
}
