package io.lxmf;

import io.lxmf.rns.RNS;
import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSResource;
import io.lxmf.support.StubDestination;
import io.lxmf.support.StubIdentity;
import io.lxmf.support.StubLink;
import io.lxmf.support.StubPacket;
import io.lxmf.support.StubResource;
import io.lxmf.support.TestProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.msgpack.core.MessageBufferPacker;
import org.msgpack.core.MessagePack;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Propagation node")
class PropagationNodeTest {

    /** Lowest stamp value the test nodes accept: minimum cost 13, minus flexibility 3. */
    private static final double ACCEPTED_COST = 10;
    private static final double PEERING_COST  = 6;

    @TempDir Path dir;
    private TestProvider rns;
    private List<byte[]> staticPeers = List.of();

    private final class Node {
        final StubIdentity identity;
        final Path storage;
        final LXMRouter router;
        final StubDestination destination;

        Node(String name, StubIdentity identity) {
            this.identity = identity;
            storage = dir.resolve(name);
            rns.remember(identity);
            router = new LXMRouter(identity, storage.toString(), new LXMRouter.Builder()
                    .propagationCost(13).peeringCost(PEERING_COST).syncLimit(1000).staticPeers(staticPeers));
            router.enablePropagation();
            destination = rns.destinations.stream()
                    .filter(d -> d.getParentIdentity() == identity
                            && d.requestHandlers.containsKey(LXMPeer.OFFER_REQUEST_PATH))
                    .reduce((a, b) -> b).orElseThrow();
        }

        byte[] hash() { return identity.getHash(); }

        StubLink inboundLink(StubIdentity remote) {
            StubLink link = new StubLink();
            link.remoteIdentity = remote;
            destination.linkEstablishedCallback.accept(link);
            return link;
        }

        Object request(String path, StubLink link, Object data) {
            return destination.requestHandlers.get(path).handle(path, data, RNS.randomBytes(16),
                    link.getLinkId(), link.getRemoteIdentity(), 0);
        }

        File[] storedFiles() { return storage.resolve("lxmf/messagestore").toFile().listFiles(); }
    }

    @BeforeEach
    void setup() {
        rns = TestProvider.install();
        rns.recordResources();
        rns.links.clear();
        rns.destinations.clear();
        rns.pathsKnown = true;
    }

    @AfterEach
    void cleanup() {
        rns.pathsKnown = false;
        rns.setResourceHandler(null);
        rns.appData.clear();
    }

    /** A message for {@code recipient} with a propagation stamp. */
    private static byte[] stamped(byte[] recipient, int size) {
        byte[] lxm = RNS.concat(recipient, RNS.randomBytes(size));
        return RNS.concat(lxm, LXStamper.generateStamp(RNS.fullHash(lxm), ACCEPTED_COST, 0).stamp);
    }

    private static byte[] unstamped(byte[] recipient) {
        while (true) {
            byte[] lxm   = RNS.concat(recipient, RNS.randomBytes(150));
            byte[] blob  = RNS.concat(lxm, new byte[LXStamper.STAMP_SIZE]);
            if (LXStamper.validatePnStamp(blob, ACCEPTED_COST) == null) return blob;
        }
    }

    private static byte[] transientId(byte[] blob) {
        return RNS.fullHash(Arrays.copyOf(blob, blob.length - LXStamper.STAMP_SIZE));
    }

    private static byte[] bundle(byte[]... messages) throws Exception {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        LXMessage.packAnyValue(packer, Arrays.asList(1.0, Arrays.asList(messages)));
        return packer.toByteArray();
    }

    private static StubPacket upload(StubLink link, byte[] data) {
        StubPacket packet = new StubPacket(link.asDestination(), data);
        link.packetCallback.onPacket(data, packet);
        return packet;
    }

    private static void transfer(StubLink link, byte[] data) {
        StubResource resource = new StubResource(data, link, null);
        link.resourceStartCallback.onResourceStart(resource);
        resource.conclude(RNSResource.COMPLETE);
    }

    private static LXMRouter.PeerParams params(long timebase, double peeringCost) {
        return new LXMRouter.PeerParams(timebase, 256, 10240, 13, 3, peeringCost, Map.of());
    }

    @Test
    @DisplayName("a client upload is confirmed, stored, and still there after a restart")
    void uploadSurvivesRestart() throws Exception {
        Node node = new Node("node", new StubIdentity());
        byte[] blob = stamped(RNS.randomBytes(16), 150);
        assertEquals(1, upload(node.inboundLink(null), bundle(blob)).proofs);

        double value = node.router.getStampValue(transientId(blob));
        assertEquals(1, node.storedFiles().length);
        String filename = node.storedFiles()[0].getName();
        assertTrue(filename.startsWith(RNS.hexrep(transientId(blob), false) + "_"), filename);

        Node restarted = new Node("node", node.identity);
        assertEquals(value, restarted.router.getStampValue(transientId(blob)));
        assertArrayEquals(blob, Files.readAllBytes(
                Path.of(restarted.router.getPropagationEntryPath(transientId(blob)))));
    }

    @Test
    @DisplayName("messages stored by earlier versions are found")
    void legacyFilenames() throws Exception {
        byte[] blob = stamped(RNS.randomBytes(16), 150);
        Path store = Files.createDirectories(dir.resolve("node/lxmf/messagestore"));
        Files.write(store.resolve(RNS.hexrep(transientId(blob)) + "_1.767E9_12"), blob);
        assertEquals(12.0, new Node("node", new StubIdentity()).router.getStampValue(transientId(blob)));
    }

    @Test
    void invalidUploadIsRejected() throws Exception {
        Node node = new Node("node", new StubIdentity());
        StubLink link = node.inboundLink(null);
        assertEquals(0, upload(link, bundle(unstamped(RNS.randomBytes(16)))).proofs);
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        LXMessage.packAnyValue(packer, List.of(LXMPeer.ERROR_INVALID_STAMP));
        assertArrayEquals(packer.toByteArray(), link.packets.get(0).data);
        assertEquals(RNSLink.CLOSED, link.getStatus());
        assertEquals(0, node.storedFiles().length);
    }

    @Test
    void acceptsResourcesUpToSyncLimit() {
        StubLink link = new Node("node", new StubIdentity()).inboundLink(null);
        assertTrue(link.accepts(1_000_000));
        assertFalse(link.accepts(1_000_001));
    }

    @Test
    @DisplayName("two nodes synchronise messages")
    void sync() throws Exception {
        Node a = new Node("a", new StubIdentity());
        Node b = new Node("b", new StubIdentity());
        byte[] both = stamped(RNS.randomBytes(16), 150), first = stamped(RNS.randomBytes(16), 150),
               second = stamped(RNS.randomBytes(16), 150);
        a.router.peer(b.hash(), params(1, PEERING_COST));
        b.router.peer(a.hash(), params(1, PEERING_COST));
        StubLink client = a.inboundLink(null);
        for (byte[] blob : List.of(both, first, second)) upload(client, bundle(blob));
        upload(b.inboundLink(null), bundle(both));
        a.router.flushQueues();

        // Peers are restored from storage with their unhandled messages
        LXMPeer peerB = LXMPeer.fromBytes(peerOf(a, b), a.router);
        assertEquals(3, peerB.getUnhandledMessageCount());
        assertTrue(peerB.generatePeeringKey());

        peerB.sync();
        StubLink outbound = rns.links.get(0);
        peerB.linkEstablished(outbound);
        StubLink inbound = b.inboundLink(a.identity);
        // Requests arrive decoded from msgpack, where arrays become lists
        Object response = b.request(LXMPeer.OFFER_REQUEST_PATH, inbound,
                Arrays.asList((Object[]) outbound.requests.get(0).data));
        assertEquals(2, ((List<?>) response).size());

        outbound.requests.get(0).respond(response);
        transfer(inbound, outbound.resources.get(0).getData());
        assertTrue(b.router.hasPropagationEntry(transientId(first)));
        assertTrue(b.router.hasPropagationEntry(transientId(second)));
        assertEquals(RNSLink.ACTIVE, inbound.getStatus());

        outbound.resources.get(0).conclude(RNSResource.COMPLETE);
        assertEquals(LXMPeer.IDLE, peerB.state);
        assertEquals(0, peerB.getUnhandledMessages().size());
        assertEquals(2, peerB.outgoing);

        // Everything offered again is known by now
        assertEquals(false, b.request(LXMPeer.OFFER_REQUEST_PATH, inbound,
                Arrays.asList(peerB.peeringKey[0], List.of(transientId(first)))));
    }

    /** Serialized state of node {@code to} as a peer of {@code from}. */
    private static byte[] peerOf(Node from, Node to) throws Exception {
        from.router.exitHandler();
        var up = MessagePack.newDefaultUnpacker(Files.readAllBytes(from.storage.resolve("lxmf/peers")));
        assertEquals(1, up.unpackArrayHeader());
        return up.readPayload(up.unpackBinaryHeader());
    }

    @Test
    void offersNeedIdentityAndPeeringKey() {
        Node node = new Node("node", new StubIdentity());
        StubIdentity remote = new StubIdentity();
        List<Object> offer = Arrays.asList(new byte[32], List.of(RNS.randomBytes(32)));
        assertEquals(LXMPeer.ERROR_NO_IDENTITY, node.request(LXMPeer.OFFER_REQUEST_PATH, node.inboundLink(null), offer));
        assertEquals(LXMPeer.ERROR_INVALID_DATA, node.request(LXMPeer.OFFER_REQUEST_PATH, node.inboundLink(remote), List.of()));
        byte[] id = RNS.concat(node.hash(), remote.getHash());
        byte[] bad = new byte[32];
        while (LXStamper.validatePeeringKey(id, bad, PEERING_COST)) bad = RNS.randomBytes(32);
        assertEquals(LXMPeer.ERROR_INVALID_KEY, node.request(LXMPeer.OFFER_REQUEST_PATH, node.inboundLink(remote),
                Arrays.asList(bad, List.of(RNS.randomBytes(32)))));
    }

    @Test
    @DisplayName("several messages without a peering key are refused")
    void bulkTransferWithoutKey() throws Exception {
        Node node = new Node("node", new StubIdentity());
        StubLink link = node.inboundLink(new StubIdentity());
        transfer(link, bundle(stamped(RNS.randomBytes(16), 150), stamped(RNS.randomBytes(16), 150)));
        assertEquals(RNSLink.CLOSED, link.getStatus());
        assertEquals(0, node.storedFiles().length);
    }

    @Test
    void peerSendingInvalidStampsIsThrottled() throws Exception {
        Node node = new Node("node", new StubIdentity());
        StubIdentity remote = new StubIdentity();
        transfer(node.inboundLink(remote), bundle(unstamped(RNS.randomBytes(16))));
        assertEquals(LXMPeer.ERROR_THROTTLED, node.request(LXMPeer.OFFER_REQUEST_PATH, node.inboundLink(remote),
                Arrays.asList(new byte[32], List.of())));
    }

    @Test
    void peeringRules() {
        LXMRouter router = new Node("node", new StubIdentity()).router;
        byte[] peer = RNS.randomBytes(16);
        router.peer(peer, params(100, LXMRouter.MAX_PEERING_COST + 0.5));
        assertFalse(router.hasPeer(peer), "too expensive");

        router.peer(peer, params(100, 18));
        assertTrue(router.hasPeer(peer));
        router.unpeer(peer, 99);
        assertTrue(router.hasPeer(peer), "outdated request to unpeer");
        router.peer(peer, params(101, LXMRouter.MAX_PEERING_COST + 0.5));
        assertFalse(router.hasPeer(peer), "became too expensive");
    }

    @Test
    @DisplayName("a client lists, downloads and purges its messages")
    void download() throws Exception {
        Node node = new Node("node", new StubIdentity());
        StubIdentity client = new StubIdentity();
        byte[] small = stamped(client.getHash(), 150), large = stamped(client.getHash(), 300),
               other = stamped(RNS.randomBytes(16), 150);
        StubLink link = node.inboundLink(client);
        for (byte[] blob : List.of(large, small, other)) upload(link, bundle(blob));

        List<?> available = (List<?>) node.request(LXMPeer.MESSAGE_GET_PATH, link, Arrays.asList(null, null));
        assertEquals(2, available.size());
        assertArrayEquals(transientId(small), (byte[]) available.get(0));

        // The limit of 0.3 kB leaves no room for the larger message
        List<?> messages = (List<?>) node.request(LXMPeer.MESSAGE_GET_PATH, link,
                Arrays.asList(available, null, 0.3));
        assertEquals(1, messages.size());
        assertArrayEquals(transientId(small), RNS.fullHash((byte[]) messages.get(0)));

        node.request(LXMPeer.MESSAGE_GET_PATH, link,
                Arrays.asList(null, List.of(transientId(small), transientId(other))));
        assertFalse(node.router.hasPropagationEntry(transientId(small)));
        assertTrue(node.router.hasPropagationEntry(transientId(other)));

        // A purged message isn't accepted again, also after a restart
        node.router.exitHandler();
        Node restarted = new Node("node", node.identity);
        upload(restarted.inboundLink(null), bundle(small));
        assertFalse(restarted.router.hasPropagationEntry(transientId(small)));
    }

    @Test
    @DisplayName("sync offers are postponed at the inbound sync limit, except from static peers")
    void inboundSyncLimit() throws Exception {
        StubIdentity fixed = new StubIdentity();
        staticPeers = List.of(fixed.getHash());
        Node node = new Node("node", new StubIdentity());
        byte[] blob = stamped(RNS.randomBytes(16), 150);

        List<StubLink> busy = new java.util.ArrayList<>();
        for (int i = 0; i < LXMRouter.MAX_INBOUND_SYNCS; i++) {
            StubLink link = node.inboundLink(new StubIdentity());
            assertEquals(true, offer(node, link, transientId(blob)));
            assertTrue(link.accepts(1000));
            busy.add(link);
        }
        StubLink late = node.inboundLink(new StubIdentity());
        assertEquals(LXMPeer.ERROR_THROTTLED, offer(node, late, transientId(blob)));
        assertEquals(true, offer(node, node.inboundLink(fixed), transientId(blob)));

        // A failed transfer makes room again
        StubResource failed = new StubResource(new byte[0], busy.get(0), null);
        busy.get(0).resourceStartCallback.onResourceStart(failed);
        failed.conclude(RNSResource.FAILED);
        assertEquals(true, offer(node, late, transientId(blob)));
    }

    private static Object offer(Node node, StubLink link, byte[] transientId) {
        byte[] id  = RNS.concat(node.hash(), link.getRemoteIdentity().getHash());
        byte[] key = LXStamper.generateStamp(id, PEERING_COST, 0).stamp;
        return node.request(LXMPeer.OFFER_REQUEST_PATH, link, Arrays.asList(key, List.of(transientId)));
    }

    @Test
    void syncPoolPrefersFastAndUntriedPeers() {
        LXMRouter router = new Node("node", new StubIdentity()).router;
        List<LXMPeer> waiting = new java.util.ArrayList<>();
        for (double rate : new double[]{10, 0, 30, 0, 20, 0}) {
            LXMPeer p = new LXMPeer(router, RNS.randomBytes(16));
            p.syncTransferRate = rate;
            waiting.add(p);
        }
        assertEquals(List.of(waiting.get(2), waiting.get(4), waiting.get(1), waiting.get(3)),
                LXMRouter.syncPool(waiting));
    }

    @Test
    @DisplayName("one peer is synced at a time, and long unreachable ones are dropped")
    void syncPeers() throws Exception {
        Node node = new Node("node", new StubIdentity());
        for (int i = 0; i < 4; i++) {
            StubIdentity remote = new StubIdentity();
            rns.remember(remote);
            node.router.peer(remote.getHash(), params(1, 1));
            assertTrue(node.router.getPeer(remote.getHash()).generatePeeringKey());
        }
        byte[] gone = RNS.randomBytes(16);
        node.router.peer(gone, params(1, 1));
        node.router.getPeer(gone).lastHeard = 1;
        upload(node.inboundLink(null), bundle(stamped(RNS.randomBytes(16), 150)));
        node.router.flushQueues();

        node.router.syncPeers();
        Thread.sleep(300);
        assertEquals(1, rns.links.size());
        assertFalse(node.router.hasPeer(gone));
    }

    @Test
    @DisplayName("rotation drops the peers that accept the fewest messages")
    void rotation() {
        StubIdentity fixed = new StubIdentity();
        staticPeers = List.of(fixed.getHash());
        Node node = new Node("node", new StubIdentity());
        List<byte[]> hashes = new java.util.ArrayList<>();
        for (int i = 0; i < LXMRouter.MAX_PEERS - 1; i++) {
            byte[] hash = RNS.randomBytes(16);
            node.router.peer(hash, params(1, 1));
            hashes.add(hash);
            LXMPeer p = node.router.getPeer(hash);
            p.lastSyncAttempt = 1;
            p.offered  = 100;
            p.outgoing = 40 + i;
        }
        node.router.getPeer(fixed.getHash()).lastSyncAttempt = 1;
        node.router.getPeer(hashes.get(2)).offered = 0;

        byte[] excess = RNS.randomBytes(16);
        node.router.peer(excess, params(1, 1));
        assertFalse(node.router.hasPeer(excess), "peer limit");

        // Two places are kept free
        node.router.rotatePeers();
        assertFalse(node.router.hasPeer(hashes.get(0)));
        assertFalse(node.router.hasPeer(hashes.get(1)));
        for (byte[] hash : hashes.subList(2, hashes.size())) assertTrue(node.router.hasPeer(hash));
        assertTrue(node.router.hasPeer(fixed.getHash()));
    }

    @Test
    void statsIdentifyPeersByHash() {
        LXMRouter router = new Node("node", new StubIdentity()).router;
        byte[] hash = RNS.randomBytes(16);
        router.peer(hash, new LXMRouter.PeerParams(1, 256, 10240, 13, 3, 1,
                Map.of(LXMF.PN_META_IMPL_NAME, "lxmd", LXMF.PN_META_VERSION, "1.3.2")));
        Map<?, ?> peers = (Map<?, ?>) router.compileStats().get("peers");
        assertArrayEquals(hash, (byte[]) peers.keySet().iterator().next());
        Map<?, ?> peer = (Map<?, ?>) peers.values().iterator().next();
        assertEquals("lxmd", peer.get("remote_impl"));
        assertEquals("1.3.2", peer.get("remote_vers"));
    }

    @Test
    @DisplayName("an upload that can't be stored is not confirmed, and accepted later")
    void uploadWithFullDisk() throws Exception {
        Node node = new Node("node", new StubIdentity());
        Path store = node.storage.resolve("lxmf/messagestore"), moved = node.storage.resolve("moved");
        byte[] data = bundle(stamped(RNS.randomBytes(16), 150));
        Files.move(store, moved);
        assertEquals(0, upload(node.inboundLink(null), data).proofs);
        Files.move(moved, store);
        assertEquals(1, upload(node.inboundLink(null), data).proofs);
        assertEquals(1, node.storedFiles().length);
    }

    @Test
    @DisplayName("messages queued for peers are offered after a restart")
    void queuedMessagesSurviveExit() throws Exception {
        Node node = new Node("node", new StubIdentity());
        StubIdentity peer = new StubIdentity();
        rns.remember(peer);
        node.router.peer(peer.getHash(), params(1, 1));
        upload(node.inboundLink(null), bundle(stamped(RNS.randomBytes(16), 150)));
        node.router.exitHandler();
        Node restarted = new Node("node", node.identity);
        assertEquals(1, restarted.router.getPeer(peer.getHash()).getUnhandledMessages().size());
    }

    @Test
    @DisplayName("announces the link cost of the Python reference")
    void announcesLinkCost() {
        assertEquals(3.25, new Node("cost", new StubIdentity()).destination.linkCost);
    }
}
