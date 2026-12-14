package ac.grim.grimac.api.storage.instance;

import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServerOwnershipGateTest {

    @Test
    void leasesExpireAtNegativeOriginsAndAcrossWraparound() {
        for (long origin : new long[]{-50_000_000L, Long.MAX_VALUE - 100L}) {
            AtomicLong clock = new AtomicLong(origin);
            ServerOwnershipGate gate = new ServerOwnershipGate(true, clock::get);
            gate.open(UUID.randomUUID(), UUID.randomUUID(), 10, 1);
            clock.addAndGet(8_999_999L);
            assertTrue(gate.allowWrites());
            clock.addAndGet(2L);
            assertFalse(gate.allowWrites());
        }
    }

    @Test
    void renewalRecoversExpiredLeaseButCannotUndoExplicitClosure() {
        AtomicLong clock = new AtomicLong();
        ServerOwnershipGate gate = new ServerOwnershipGate(true, clock::get);
        UUID startup = UUID.randomUUID();
        UUID fence = UUID.randomUUID();
        gate.open(startup, fence, 10, 0);
        long first = gate.activeLeaseGeneration();
        clock.addAndGet(11_000_000L);
        assertFalse(gate.allowWrites());
        gate.extend(startup, fence, 10, 0);
        assertTrue(gate.allowWrites());
        assertFalse(gate.allowWrites(first));

        gate.close("shutdown");
        gate.extend(startup, fence, 10, 0);
        assertFalse(gate.allowWrites());
        assertEquals("shutdown", gate.closeReason());
        gate.open(startup, fence, 10, 0);
        assertTrue(gate.allowWrites());
    }

    @Test
    void disabledGateAlwaysAllowsWrites() {
        ServerOwnershipGate gate = ServerOwnershipGate.disabled();

        gate.close("ignored");

        assertFalse(gate.enforced());
        assertTrue(gate.allowWrites());
    }

    @Test
    void enforcedGateRequiresOpenOwnership() {
        ServerOwnershipGate gate = new ServerOwnershipGate(true);

        assertTrue(gate.enforced());
        assertFalse(gate.allowWrites());

        gate.open(UUID.randomUUID(), UUID.randomUUID(), 30_000L, 5_000L);
        assertTrue(gate.allowWrites());

        gate.close("shutdown");
        assertFalse(gate.allowWrites());
        assertEquals("shutdown", gate.closeReason());
    }

    @Test
    void extendWithWrongTokenClosesGate() {
        ServerOwnershipGate gate = new ServerOwnershipGate(true);
        UUID startupId = UUID.randomUUID();
        UUID fence = UUID.randomUUID();

        gate.open(startupId, fence, 30_000L, 5_000L);
        gate.extend(startupId, UUID.randomUUID(), 30_000L, 5_000L);

        assertFalse(gate.allowWrites());
        assertEquals("ownership-token-mismatch", gate.closeReason());
    }

    @Test
    void localDeadlineExpiryClosesGate() throws InterruptedException {
        ServerOwnershipGate gate = new ServerOwnershipGate(true);

        gate.open(UUID.randomUUID(), UUID.randomUUID(), 1L, 0L);
        Thread.sleep(25L);

        assertFalse(gate.allowWrites());
        assertEquals("local-lease-deadline-expired", gate.closeReason());
    }
}
