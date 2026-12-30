package io.lxmf;

import io.lxmf.rns.RNS;
import io.lxmf.rns.RNSDestination;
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
import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("LXMRouter sending and receiving")
class SendReceiveTest {

    private static final double COST = 6.5;

    @TempDir Path dir;
    private TestProvider rns;

    /** A router with one delivery destination, and the messages it has received. */
    private final class Node {
        final StubIdentity identity;
        final String storage;
        final LXMRouter router;
        final StubDestination destination;
        final List<LXMessage> received = new CopyOnWriteArrayList<>();

        Node(String name, StubIdentity identity, Double stampCost) {
            this.identity = identity;
            storage = dir.resolve(name).toString();
            router = new LXMRouter(new StubIdentity(), storage, new LXMRouter.Builder().enforceStamps(true));
            destination = (StubDestination) router.registerDeliveryIdentity(identity, name, stampCost);
            router.registerDeliveryCallback(received::add);
            rns.remember(identity);
        }

        /** Open a link to this node, as a remote sender would. */
        StubLink inboundLink() {
            StubLink link = new StubLink();
            destination.linkEstablishedCallback.accept(link);
            return link;
        }
    }

    @BeforeEach
    void setup() {
        rns = TestProvider.install();
        rns.recordResources();
        rns.links.clear();
        rns.pathsKnown = true;
    }

    @AfterEach
    void cleanup() {
        rns.pathsKnown = false;
        rns.setResourceHandler(null);
        rns.appData.clear();
    }

    private static LXMessage message(Node from, Node to, String content, int method, boolean ticket) {
        return new LXMessage(new StubDestination(to.identity), from.destination, content, "",
                null, method, null, null, null, ticket);
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20_000;
        while (!condition.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < deadline, "Timed out waiting for " + what);
            Thread.sleep(10);
        }
    }

    /** Wait for the sender to use its link, running the outbound job as the job loop would. */
    private StubLink outboundLink(Node sender, BooleanSupplier done) throws InterruptedException {
        await("transmission", () -> { sender.router.processOutbound(); return !rns.links.isEmpty() && done.getAsBoolean(); });
        return rns.links.get(rns.links.size() - 1);
    }

    private StubPacket sentPacket(Node sender) throws InterruptedException {
        StubLink link = outboundLink(sender, () -> {
            List<StubPacket> p = rns.links.get(rns.links.size() - 1).packets;
            return !p.isEmpty() && p.get(p.size() - 1).isSent();
        });
        return link.packets.get(link.packets.size() - 1);
    }

    private StubResource sentResource(Node sender) throws InterruptedException {
        return outboundLink(sender, () -> !rns.links.get(rns.links.size() - 1).resources.isEmpty())
                .resources.get(0);
    }

    @Test
    @DisplayName("a message is sent with the stamp its recipient requires")
    void stampedDirectMessage() throws Exception {
        Node alice = new Node("alice", new StubIdentity(), null);
        Node bob   = new Node("bob", new StubIdentity(), COST);
        alice.router.updateStampCost(bob.destination.getHash(), COST);

        LXMessage sent = message(alice, bob, "hello", LXMessage.DIRECT, false);
        alice.router.sendMessage(sent);
        StubPacket packet = sentPacket(alice);

        StubPacket inbound = new StubPacket(new StubLink().asDestination(), packet.data);
        bob.inboundLink().packetCallback.onPacket(packet.data, inbound);
        await("delivery", () -> !bob.received.isEmpty());

        assertEquals(1, inbound.proofs);
        assertEquals("hello", bob.received.get(0).contentAsString());
        assertTrue(bob.received.get(0).stampValid);
        assertEquals(LXMessage.DIRECT, bob.received.get(0).getMethod());
        assertTrue(bob.received.get(0).transportEncrypted);
        assertTrue(bob.received.get(0).stampValue >= COST);

        packet.confirmDelivery();
        assertEquals(LXMessage.DELIVERED, sent.state);
        alice.router.processOutbound();
        assertTrue(alice.router.getPendingOutbound().isEmpty());
    }

    @Test
    void unstampedMessageIsRejected() throws Exception {
        Node alice = new Node("alice", new StubIdentity(), null);
        Node bob   = new Node("bob", new StubIdentity(), COST);

        LXMessage bad = message(alice, bob, "no stamp", LXMessage.DIRECT, false);
        bad.deferStamp = false;
        bad.pack();
        LXMessage good = message(alice, bob, "stamped", LXMessage.DIRECT, false);
        good.stampCost = COST;
        good.deferStamp = false;
        good.pack();

        StubLink link = bob.inboundLink();
        receive(link, bad.packed);
        receive(link, good.packed);
        await("delivery", () -> !bob.received.isEmpty());
        Thread.sleep(200);
        assertEquals(1, bob.received.size());
        assertEquals("stamped", bob.received.get(0).contentAsString());
    }

    private static void receive(StubLink link, byte[] data) {
        link.packetCallback.onPacket(data, new StubPacket(link.asDestination(), data));
    }

    @Test
    @DisplayName("a large message is sent and received as a resource")
    void largeMessage() throws Exception {
        Node alice = new Node("alice", new StubIdentity(), null);
        Node bob   = new Node("bob", new StubIdentity(), null);

        LXMessage sent = message(alice, bob, "x".repeat(2000), LXMessage.DIRECT, false);
        alice.router.sendMessage(sent);
        StubResource outbound = sentResource(alice);
        assertNotNull(outbound.getLink());

        StubLink link = bob.inboundLink();
        assertTrue(link.accepts(LXMRouter.DELIVERY_LIMIT * 1000L));
        assertFalse(link.accepts(LXMRouter.DELIVERY_LIMIT * 1000L + 1));
        StubResource inbound = new StubResource(outbound.getData(), link, null);
        link.resourceStartCallback.onResourceStart(inbound);
        inbound.conclude(RNSResource.COMPLETE);
        assertEquals(1, bob.received.size());
        assertEquals(2000, bob.received.get(0).content.length);

        outbound.conclude(RNSResource.COMPLETE);
        assertEquals(LXMessage.DELIVERED, sent.state);
    }

    @Test
    @DisplayName("a failed transfer closes the link and queues the message for another attempt")
    void failedTransfers() throws Exception {
        Node alice = new Node("alice", new StubIdentity(), null);
        Node bob   = new Node("bob", new StubIdentity(), null);

        LXMessage large = message(alice, bob, "x".repeat(2000), LXMessage.DIRECT, false);
        alice.router.sendMessage(large);
        StubResource resource = sentResource(alice);
        rns.pathsKnown = false; // no immediate retry
        resource.conclude(RNSResource.FAILED);
        assertEquals(LXMessage.OUTBOUND, large.state);
        assertEquals(RNSLink.CLOSED, resource.getLink().getStatus());

        rns.pathsKnown = true;
        rns.links.clear();
        Node carol = new Node("carol", new StubIdentity(), null);
        LXMessage small = message(carol, bob, "hi", LXMessage.DIRECT, false);
        carol.router.sendMessage(small);
        StubPacket packet = sentPacket(carol);
        rns.pathsKnown = false;
        packet.timeOut();
        assertEquals(LXMessage.OUTBOUND, small.state);
        assertEquals(RNSLink.CLOSED, packet.getDestination().getUnderlyingLink().getStatus());
    }

    @Test
    @DisplayName("a retransmitted message is proved again but delivered once")
    void duplicates() throws Exception {
        Node alice = new Node("alice", new StubIdentity(), null);
        Node bob   = new Node("bob", new StubIdentity(), null);
        LXMessage m = message(alice, bob, "once", LXMessage.DIRECT, false);
        m.pack();

        StubLink link = bob.inboundLink();
        StubPacket first  = new StubPacket(link.asDestination(), m.packed);
        StubPacket second = new StubPacket(link.asDestination(), m.packed);
        link.packetCallback.onPacket(m.packed, first);
        link.packetCallback.onPacket(m.packed, second);
        await("delivery", () -> !bob.received.isEmpty());
        Thread.sleep(200);
        assertEquals(1, bob.received.size());
        assertEquals(1, first.proofs);
        assertEquals(1, second.proofs);
        assertTrue(bob.router.hasMessage(m.hash));
    }

    @Test
    void ignoredSource() throws Exception {
        Node alice = new Node("alice", new StubIdentity(), null);
        Node carol = new Node("carol", new StubIdentity(), null);
        Node bob   = new Node("bob", new StubIdentity(), null);
        bob.router.ignoreDestination(alice.destination.getHash());

        StubLink link = bob.inboundLink();
        for (Node sender : List.of(alice, carol)) {
            LXMessage m = message(sender, bob, "hi", LXMessage.DIRECT, false);
            m.pack();
            receive(link, m.packed);
        }
        await("delivery", () -> !bob.received.isEmpty());
        Thread.sleep(200);
        assertEquals(1, bob.received.size());
        assertArrayEquals(carol.destination.getHash(), bob.received.get(0).getSourceHash());
    }

    @Test
    @DisplayName("a propagated message carries a stamp for the propagation node")
    void propagatedMessage() throws Exception {
        LXMRouter node = new LXMRouter(new StubIdentity(), dir.resolve("node").toString(),
                new LXMRouter.Builder().propagationCost(13.5));
        StubIdentity nodeIdentity = new StubIdentity();
        rns.remember(nodeIdentity);
        rns.appData.put(ByteBuffer.wrap(nodeIdentity.getHash()), node.getPropagationNodeAppData());

        Node alice = new Node("alice", new StubIdentity(), null);
        Node bob   = new Node("bob", new StubIdentity(), COST);
        alice.router.updateStampCost(bob.destination.getHash(), COST);
        alice.router.setOutboundPropagationNode(nodeIdentity.getHash());

        LXMessage sent = message(alice, bob, "hello", LXMessage.PROPAGATED, false);
        alice.router.sendMessage(sent);
        StubPacket packet = sentPacket(alice);

        try (MessageUnpacker up = MessagePack.newDefaultUnpacker(packet.data)) {
            List<?> bundle = (List<?>) LXMessage.unpackAnyValue(up);
            byte[] blob = (byte[]) ((List<?>) bundle.get(1)).get(0);
            LXStamper.ValidatedPnStamp stamp = LXStamper.validatePnStamp(blob, 13.5);
            assertNotNull(stamp);
            assertArrayEquals(sent.transientId, stamp.transientId);
            // The stub destination doesn't encrypt, so this is the message itself
            LXMessage inner = LXMessage.unpackFromBytes(stamp.lxmData, LXMessage.PROPAGATED);
            assertTrue(inner.validateStamp(COST, null));
        }
        packet.confirmDelivery();
        assertEquals(LXMessage.SENT, sent.state);
    }

    /** Alice, using a propagation node that asks for a low stamp cost. */
    private Node propagationClient() {
        LXMRouter node = new LXMRouter(new StubIdentity(), dir.resolve("node").toString(),
                new LXMRouter.Builder().propagationCost(13));
        StubIdentity nodeIdentity = new StubIdentity();
        rns.remember(nodeIdentity);
        rns.appData.put(ByteBuffer.wrap(nodeIdentity.getHash()), node.getPropagationNodeAppData());
        Node alice = new Node("alice", new StubIdentity(), null);
        alice.router.setOutboundPropagationNode(nodeIdentity.getHash());
        return alice;
    }

    /** What a propagation node does when it receives an invalid stamp. */
    private static void rejectStamp(StubLink link) {
        byte[] signal = {(byte) 0x91, (byte) 0xcc, (byte) LXMPeer.ERROR_INVALID_STAMP};
        link.packetCallback.onPacket(signal, new StubPacket(link.asDestination(), signal));
        link.teardown();
    }

    private LXMessage upload(Node alice, Node bob, String content, List<LXMessage> failed) {
        LXMessage m = message(alice, bob, content, LXMessage.PROPAGATED, false);
        m.registerFailedCallback(failed::add);
        alice.router.sendMessage(m);
        return m;
    }

    @Test
    @DisplayName("an upload that the propagation node rejects is not retried")
    void rejectedUpload() throws Exception {
        Node alice = propagationClient(), bob = new Node("bob", new StubIdentity(), null);
        List<LXMessage> failed = new CopyOnWriteArrayList<>();
        LXMessage m = upload(alice, bob, "hello", failed);
        StubPacket packet = sentPacket(alice);

        rejectStamp(rns.links.get(0));
        await("rejection", () -> { alice.router.processOutbound(); return !failed.isEmpty(); });
        packet.timeOut();
        alice.router.processOutbound();
        assertEquals(LXMessage.REJECTED, m.state);
        assertEquals(List.of(m), failed);
        assertTrue(alice.router.getPendingOutbound().isEmpty());
    }

    @Test
    @DisplayName("only the rejected one of several uploads fails")
    void rejectedUploadAmongOthers() throws Exception {
        Node alice = propagationClient(), bob = new Node("bob", new StubIdentity(), null);
        List<LXMessage> failed = new CopyOnWriteArrayList<>();
        LXMessage bad = upload(alice, bob, "bad", failed), good = upload(alice, bob, "good", failed);
        await("both uploads", () -> {
            alice.router.processOutbound();
            return !rns.links.isEmpty() && rns.links.get(0).packets.stream().filter(StubPacket::isSent).count() == 2;
        });
        rejectStamp(rns.links.get(0));
        rns.links.get(0).packets.forEach(StubPacket::timeOut);
        assertTrue(failed.isEmpty());

        // Both are sent again, but one at a time
        bad.nextDeliveryAttempt = good.nextDeliveryAttempt = 0;
        await("retry", () -> {
            alice.router.processOutbound();
            bad.nextDeliveryAttempt = good.nextDeliveryAttempt = 0;
            return rns.links.size() == 2 && !rns.links.get(1).packets.isEmpty();
        });
        alice.router.processOutbound();
        assertEquals(1, rns.links.get(1).packets.size());
        LXMessage first = bad.state == LXMessage.SENDING ? bad : good, second = first == bad ? good : bad;
        rejectStamp(rns.links.get(1));
        await("rejection", () -> { alice.router.processOutbound(); return !failed.isEmpty(); });
        assertEquals(List.of(first), failed);
        assertEquals(LXMessage.REJECTED, first.state);
        assertNotEquals(LXMessage.REJECTED, second.state);
    }

    @Test
    void cancelOutbound() throws Exception {
        Node alice = propagationClient(), bob = new Node("bob", new StubIdentity(), null);
        List<LXMessage> failed = new CopyOnWriteArrayList<>();
        LXMessage m = upload(alice, bob, "x".repeat(2000), failed);
        StubResource resource = sentResource(alice);
        alice.router.cancelOutbound(m.messageId);
        assertTrue(resource.cancelled);
        resource.conclude(RNSResource.FAILED);
        await("cancellation", () -> { alice.router.processOutbound(); return !failed.isEmpty(); });
        assertEquals(LXMessage.CANCELLED, m.state);
        assertTrue(alice.router.getPendingOutbound().isEmpty());
    }

    @Test
    void propagatedMessageWithoutNodeFails() {
        Node alice = new Node("alice", new StubIdentity(), null);
        LXMessage m = message(alice, alice, "hi", LXMessage.PROPAGATED, false);
        List<LXMessage> failed = new CopyOnWriteArrayList<>();
        m.registerFailedCallback(failed::add);
        alice.router.sendMessage(m);
        assertEquals(LXMessage.FAILED, m.state);
        assertEquals(List.of(m), failed);
    }

    @Test
    @DisplayName("a ticket replaces the stamp on replies, also after a restart")
    void tickets() throws Exception {
        Node alice = new Node("alice", new StubIdentity(), 90.0); // too costly to generate a stamp
        Node bob   = new Node("bob", new StubIdentity(), null);

        LXMessage withTicket = message(alice, bob, "reply for free", LXMessage.DIRECT, true);
        alice.router.sendMessage(withTicket);
        StubPacket packet = sentPacket(alice);
        receive(bob.inboundLink(), packet.data);
        await("delivery", () -> !bob.received.isEmpty());
        byte[] ticket = bob.router.getOutboundTicket(alice.destination.getHash());
        assertEquals(LXMessage.TICKET_LENGTH, ticket.length);

        // The recipient got a ticket, so the next message doesn't include one
        packet.confirmDelivery();
        alice.router.processOutbound();
        assertNull(alice.router.generateTicket(bob.destination.getHash()));

        // The receiving router saves tickets in the background
        await("ticket storage", () -> new LXMRouter(new StubIdentity(), bob.storage)
                .getOutboundTicket(alice.destination.getHash()) != null);
        Node bobRestarted   = new Node("bob", bob.identity, null);
        Node aliceRestarted = new Node("alice", alice.identity, 90.0);
        assertArrayEquals(ticket, bobRestarted.router.getOutboundTicket(alice.destination.getHash()));
        assertNull(aliceRestarted.router.generateTicket(bob.destination.getHash()));

        bobRestarted.router.updateStampCost(alice.destination.getHash(), 90.0);
        rns.links.clear();
        bobRestarted.router.sendMessage(message(bobRestarted, aliceRestarted, "thanks", LXMessage.DIRECT, false));
        receive(aliceRestarted.inboundLink(), sentPacket(bobRestarted).data);
        await("reply", () -> !aliceRestarted.received.isEmpty());
        assertEquals(LXMessage.COST_TICKET, aliceRestarted.received.get(0).stampValue);
    }
}
