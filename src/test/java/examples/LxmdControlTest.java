package examples;

import io.lxmf.LXMPeer;
import io.lxmf.LXMRouter;
import io.lxmf.support.StubIdentity;
import io.lxmf.support.TestProvider;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Remote lxmd commands")
class LxmdControlTest {

    @BeforeEach
    void setUp() { TestProvider.install(); }

    @Test
    @DisplayName("formats the statistics of a node without peers")
    void formatsNodeStatus(@TempDir Path dir) {
        LXMRouter node = new LXMRouter(new StubIdentity(), dir.toString(),
                new LXMRouter.Builder().propagationCost(22.5).maxPeers(7).installShutdownHook(false));
        node.enablePropagation();
        node.setMessageStorageLimit(500_000_000);

        String status = LxmdControl.formatStatus(node.compileStats(), true, true, 0);
        assertTrue(status.contains("Messagestore contains 0 messages, 0 B (0.0% utilised of 500.0 MB)"), status);
        assertTrue(status.contains("Required propagation stamp cost is 22.5, flexibility is 3"), status);
        assertTrue(status.contains("Peers   : 0 total (peer limit is 7)"), status);
        assertTrue(status.contains("Distribution factor is 0.0"), status);
        node.stop();
    }

    @Test
    @DisplayName("formats peers, including values that are not known yet")
    void formatsPeers() {
        Map<String, Object> peer = new LinkedHashMap<>();
        peer.put("type", "discovered");
        peer.put("alive", true);
        peer.put("name", "Node\u001b[31m\n\u202eName");
        peer.put("last_heard", 1000);
        peer.put("network_distance", 1);
        peer.put("rx_bytes", 2000);
        peer.put("acceptance_rate", 0.5);
        peer.put("messages", Map.of("offered", 4, "outgoing", 2, "incoming", 3, "unhandled", 1));
        Map<byte[], Object> peers = new LinkedHashMap<>();
        peers.put(new byte[16], peer);
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("destination_hash", new byte[16]);
        stats.put("unpeered_propagation_incoming", 1);
        stats.put("peers", peers);

        String status = LxmdControl.formatStatus(stats, true, true, 1030);
        assertTrue(status.contains("Status     : Available, 1 hop away, last heard 30.00s ago"), status);
        assertTrue(status.contains("Running    : Unknown implementation, unknown version"), status);
        assertTrue(status.contains("Costs      : Propagation unknown (flex unknown), peering unknown"), status);
        assertTrue(status.contains("Sync key   : Not generated"), status);
        assertTrue(status.contains("4 offered, 2 outgoing, 3 incoming, 50.0% acceptance rate"), status);
        assertTrue(status.contains("1 unhandled message, never synced"), status);
        assertTrue(status.contains("Distribution factor is 0.5"), status);
        assertFalse(status.contains("\u001b") || status.contains("\u202e"), "control characters must be removed");
    }

    @Test
    @DisplayName("errors of the node end with the exit codes of the Python lxmd")
    void mapsErrors() {
        assertEquals(204, exitCode(LXMPeer.ERROR_NO_ACCESS));
        assertEquals(206, exitCode(LXMPeer.ERROR_NOT_FOUND));
        assertEquals(207, exitCode(null));
        assertDoesNotThrow(() -> LxmdControl.checked(true));
        assertEquals(203, assertThrows(LxmdControl.Failure.class, () -> LxmdControl.parseHash("12zz", "peer")).exitCode);
    }

    private static int exitCode(Object response) {
        return assertThrows(LxmdControl.Failure.class, () -> LxmdControl.checked(response)).exitCode;
    }
}
