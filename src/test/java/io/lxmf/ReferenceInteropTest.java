package io.lxmf;

import io.lxmf.handlers.LXMFPropagationAnnounceHandler;
import io.lxmf.rns.RNS;
import io.lxmf.rns.RNSDestination;
import io.lxmf.support.StubIdentity;
import io.lxmf.support.TestProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** Checks against values produced by the Python reference: LXMF 1.3.2 on RNS 1.6.2. */
@DisplayName("Interoperability with the Python reference")
class ReferenceInteropTest {

    private static final byte[] MATERIAL = RNS.fullHash("message".getBytes(StandardCharsets.UTF_8));

    /** Stamps for MATERIAL found with cost 8.5, in the current and the legacy (25 round) format. */
    private static final byte[] STAMP =
            hex("fff990eb2bb6658c706aedc33be1342c9657ec3f76b718999df41302ab193d9e");
    private static final byte[] LEGACY_STAMP =
            hex("ab337860c9579ad785ce43cb9a545b12517d6a093c6aab27aae880d13c688ac9");

    /** Name "PyNode", costs 22.5 / 3.0 / 23.2, transfer limit 256.5, sync limit 10240. */
    private static final byte[] PN_ANNOUNCE = hex(
            "98c2ce695247c0c3cb4070080000000000cd28009317031883ccfea46c786d6400a5312e332e32"
            + "01c40650794e6f646593cb4036800000000000cb4008000000000000cb4037333333333333");

    /** Name "Alice", cost 12.3. */
    private static final byte[] DELIVERY_ANNOUNCE = hex("94c405416c6963650d9100cb40289a0000000000");

    @BeforeAll
    static void setup() {
        TestProvider.install();
    }

    @Test
    @DisplayName("mantissa table matches the digest published in RNS/Stamps.py")
    void mantissaTable() {
        String joined = Arrays.stream(StampCost.TAB).mapToObj(Long::toString)
                .collect(Collectors.joining(","));
        assertEquals("55ba3ce1df224895b0dfdc102eb4359fc2f5a7efefee68df0cc90c8a8ac24f48",
                RNS.hexrep(RNS.fullHash(joined.getBytes(StandardCharsets.US_ASCII)), false));
    }

    @ParameterizedTest
    @CsvSource({
        "0,    0.0,         10000000000000000000000000000000000000000000000000000000000000000",
        "8,    8.0,         100000000000000000000000000000000000000000000000000000000000000",
        "12.3, 12.30078125, cfd2f46800000000000000000000000000000000000000000000000000000",
        "22.5, 22.5,        2d413cccf00000000000000000000000000000000000000000000000000",
        "23.2, 23.19921875, 1bdf69c3f00000000000000000000000000000000000000000000000000",
        "100,  100.0,       1000000000000000000000000000000000000000"})
    void costArithmetic(double cost, double quantized, String target) {
        assertEquals(quantized, StampCost.quantize(cost));
        assertEquals(new BigInteger(target, 16), StampCost.target(cost));
    }

    @Test
    void stampValues() {
        assertEquals(8.8984375, LXStamper.stampValue(MATERIAL, STAMP));
        assertEquals(9.15234375, LXStamper.stampValue(LXStamper.stampWorkblock(MATERIAL, 25), LEGACY_STAMP));
    }

    @Test
    @DisplayName("stamp validity changes exactly at the stamp's value")
    void validityBoundary() {
        assertTrue(LXStamper.stampValid(STAMP, 8.8984375, MATERIAL));
        assertFalse(LXStamper.stampValid(STAMP, 8.8984375 + 1 / 256.0, MATERIAL));
    }

    @Test
    void peeringKeysInBothFormats() {
        assertTrue(LXStamper.validatePeeringKey(MATERIAL, STAMP, 8.5));
        assertTrue(LXStamper.validatePeeringKey(MATERIAL, LEGACY_STAMP, 8.5));
        assertFalse(LXStamper.validatePeeringKey(MATERIAL, STAMP, 20));
    }

    @Test
    @DisplayName("unexpanded workblock is the material itself, so stamps stay bound to it")
    void unexpandedWorkblock() {
        assertArrayEquals(MATERIAL, LXStamper.stampWorkblock(MATERIAL, 0));
    }

    @Test
    void generatedPropagationStampValidates() {
        byte[] lxmData = RNS.randomBytes(LXMessage.LXMF_OVERHEAD + 50);
        LXStamper.GeneratedStamp gs = LXStamper.generateStamp(
                RNS.fullHash(lxmData), 6.5, LXStamper.WORKBLOCK_EXPAND_ROUNDS_PN);
        assertTrue(gs.value >= 6.5);
        assertEquals(gs.value, LXStamper.validatePnStamp(RNS.concat(lxmData, gs.stamp), 6.5).value);
    }

    @Test
    void invalidCostsAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> LXStamper.generateStamp(MATERIAL, 100.5));
        assertThrows(IllegalArgumentException.class, () -> LXStamper.generateStamp(MATERIAL, -1));
        assertThrows(IllegalArgumentException.class, () -> LXStamper.generateStamp(MATERIAL, Double.NaN));
    }

    @Test
    void decodesPropagationNodeAnnounce() {
        LXMF.PnAnnounce a = LXMF.parsePnAnnounce(PN_ANNOUNCE);
        assertNotNull(a);
        assertEquals(1767000000L, a.timebase);
        assertTrue(a.propagationEnabled);
        assertEquals(256, a.transferLimit);
        assertEquals(10240, a.syncLimit);
        assertEquals(22.5, a.stampCost);
        assertEquals(3.0, a.stampCostFlexibility);
        assertEquals(23.2, a.peeringCost);
        assertEquals("1.3.2", a.metadata.get(LXMF.PN_META_VERSION));
        assertEquals("PyNode", LXMF.pnNameFromAppData(PN_ANNOUNCE));
    }

    @Test
    void decodesDeliveryAnnounce() {
        assertEquals("Alice", LXMF.displayNameFromAppData(DELIVERY_ANNOUNCE));
        assertEquals(12.3, LXMF.stampCostFromAppData(DELIVERY_ANNOUNCE), 1 / 256.0);
        assertTrue(LXMF.compressionSupportFromAppData(DELIVERY_ANNOUNCE));
    }

    @Test
    @DisplayName("largest opportunistic content is 287 bytes")
    void singlePacketLimit() {
        assertEquals(287, LXMessage.ENCRYPTED_PACKET_MAX_CONTENT);
    }

    @Test
    void routerAnnounces(@TempDir Path dir) {
        LXMRouter router = new LXMRouter(new StubIdentity(), dir.toString(),
                new LXMRouter.Builder().name("JavaNode").propagationCost(16.5).peeringCost(18.25));

        LXMF.PnAnnounce a = LXMF.parsePnAnnounce(router.getPropagationNodeAppData());
        assertNotNull(a);
        assertEquals(16.5, a.stampCost);
        assertEquals(18.25, a.peeringCost);
        assertEquals(LXMF.VERSION, a.metadata.get(LXMF.PN_META_VERSION));

        RNSDestination dest = router.registerDeliveryIdentity(new StubIdentity(), "Bob", 8.5);
        assertEquals(8.5, LXMF.stampCostFromAppData(router.getAnnounceAppData(dest.getHash())));
        router.setInboundStampCost(dest.getHash(), null);
        assertNull(LXMF.stampCostFromAppData(router.getAnnounceAppData(dest.getHash())));
    }

    @Test
    void peerStateSurvivesReload(@TempDir Path dir) {
        LXMRouter router = new LXMRouter(new StubIdentity(), dir.toString());
        LXMPeer peer = new LXMPeer(router, RNS.randomBytes(16));
        peer.metadata = LXMF.parsePnAnnounce(PN_ANNOUNCE).metadata;
        peer.propagationStampCost = 22.5;
        peer.propagationStampCostFlexibility = 3.0;
        peer.peeringCost = 8.5;
        peer.peeringKey = new Object[]{STAMP, 8.8984375};

        LXMPeer reloaded = LXMPeer.fromBytes(peer.toBytes(), router);
        assertNotNull(reloaded);
        assertTrue(reloaded.peeringKeyReady());
        assertEquals(8.8984375, reloaded.peeringKeyValue());
        assertEquals(22.5, reloaded.propagationStampCost);
        assertEquals("PyNode", reloaded.getName());
        assertEquals("1.3.2", reloaded.metadata.get(LXMF.PN_META_VERSION));
    }

    @Test
    void autopeersWithReferenceNode(@TempDir Path dir) {
        LXMRouter router = new LXMRouter(new StubIdentity(), dir.toString());
        router.enablePropagation();
        byte[] peerHash = RNS.randomBytes(16);
        new LXMFPropagationAnnounceHandler(router)
                .receivedAnnounce(peerHash, null, PN_ANNOUNCE, null, false);
        assertTrue(router.hasPeer(peerHash));
    }

    private static byte[] hex(String s) {
        byte[] b = new BigInteger(s, 16).toByteArray();
        return b[0] == 0 ? Arrays.copyOfRange(b, 1, b.length) : b;
    }
}
