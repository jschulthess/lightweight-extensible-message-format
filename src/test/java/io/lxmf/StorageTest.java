package io.lxmf;

import io.lxmf.rns.RNS;
import io.lxmf.support.StubIdentity;
import io.lxmf.support.TestProvider;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Stored state")
class StorageTest {

    @TempDir Path dir;

    @BeforeEach
    void setup() { TestProvider.install(); }

    private LXMRouter router() { return new LXMRouter(new StubIdentity(), dir.toString()); }

    private Path state(String name) { return dir.resolve("lxmf").resolve(name); }

    private static int fileCount(Path directory) {
        File[] files = directory.toFile().listFiles();
        return files != null ? files.length : 0;
    }

    @Test
    void replacesFileWithoutLeftovers() throws IOException {
        Path file = dir.resolve("file");
        AtomicFile.write(file, new byte[]{1, 2, 3}, true);
        AtomicFile.write(file, new byte[]{4}, false);
        assertArrayEquals(new byte[]{4}, Files.readAllBytes(file));
        assertEquals(1, fileCount(dir));
    }

    @Test
    void failedWriteLeavesNothingBehind() throws IOException {
        // A directory with content can't be replaced by a file
        Path target = Files.createDirectories(dir.resolve("target"));
        Files.write(target.resolve("content"), new byte[1]);
        assertThrows(IOException.class, () -> AtomicFile.write(target, new byte[1], true));
        assertEquals(1, fileCount(dir));
    }

    @Test
    @DisplayName("readers never see a partly written file")
    void concurrentReader() throws Exception {
        Path file = dir.resolve("file");
        byte[] a = new byte[200_000], b = new byte[100_000];
        java.util.Arrays.fill(b, (byte) 1);
        AtomicFile.write(file, a, false);
        AtomicBoolean done = new AtomicBoolean();
        Thread writer = new Thread(() -> {
            try {
                for (int i = 0; i < 200; i++) AtomicFile.write(file, i % 2 == 0 ? b : a, false);
            } catch (IOException ignored) {
            } finally { done.set(true); }
        });
        writer.start();
        while (!done.get()) {
            byte[] read = Files.readAllBytes(file);
            assertArrayEquals(read[0] == 0 ? a : b, read);
        }
        writer.join();
    }

    @Test
    @DisplayName("state survives a crash after the periodic save")
    void periodicSave() {
        LXMRouter router = router();
        byte[] hash = RNS.randomBytes(16);
        router.updateStampCost(hash, 9.5);
        router.saveState();
        assertEquals(9.5, router().getOutboundStampCost(hash));
    }

    @Test
    void unchangedStateIsNotWrittenAgain() throws IOException {
        LXMRouter router = router();
        router.updateStampCost(RNS.randomBytes(16), 9.5);
        router.saveState();
        java.nio.file.attribute.FileTime old = java.nio.file.attribute.FileTime.fromMillis(1_000_000);
        Files.setLastModifiedTime(state("outbound_stamp_costs"), old);
        router.saveState();
        assertEquals(old, Files.getLastModifiedTime(state("outbound_stamp_costs")));
    }

    @Test
    @DisplayName("a damaged file is kept, and interrupted writes are cleaned up")
    void damagedFiles() throws IOException {
        Files.createDirectories(state(""));
        byte[] damaged = {(byte) 0x82, (byte) 0xc4};
        for (String name : new String[]{"outbound_stamp_costs", "available_tickets", "local_deliveries",
                "locally_processed", "peers", "node_stats"}) Files.write(state(name), damaged);
        Files.write(state(".lxmf-tmp-1"), damaged);

        LXMRouter router = router();
        router.enablePropagation();
        router.saveState();
        for (String name : new String[]{"outbound_stamp_costs", "available_tickets", "local_deliveries",
                "locally_processed", "peers", "node_stats"}) {
            assertArrayEquals(damaged, Files.readAllBytes(state(name + ".corrupt")), name);
            assertTrue(Files.size(state(name)) > 0, name);
        }
        assertFalse(Files.exists(state(".lxmf-tmp-1")));
    }

    @Test
    @DisplayName("a peer whose identity isn't known yet is kept after a restart")
    void peerWithoutIdentity() {
        byte[] hash = RNS.randomBytes(16);
        LXMRouter router = router();
        router.enablePropagation();
        router.peer(hash, new LXMRouter.PeerParams(1, 256, 10240, 13, 3, 1, Map.of()));
        router.exitHandler();
        LXMRouter restarted = router();
        restarted.enablePropagation();
        assertTrue(restarted.hasPeer(hash));
    }

    @Test
    @DisplayName("stop() saves the state, even in an interrupted thread")
    void stopSavesState() {
        LXMRouter router = router();
        byte[] hash = RNS.randomBytes(16);
        router.updateStampCost(hash, 9.5);
        Thread.currentThread().interrupt();
        router.stop();
        assertTrue(Thread.interrupted());
        assertEquals(9.5, router().getOutboundStampCost(hash));
    }
}
