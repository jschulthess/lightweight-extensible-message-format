package io.lxmf;

import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSResourceAdvertisement;
import io.lxmf.support.StubDestination;
import io.lxmf.support.StubIdentity;
import io.lxmf.support.StubLink;
import io.lxmf.support.TestProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The strategy/callback wiring that accepts inbound LXMF resources must be present on BOTH
 * link kinds (Python LXMRouter.delivery_link_established / propagation_link_established).
 */
@DisplayName("LXMRouter resource-accept wiring")
class LXMRouterResourceStrategyTest {

    @BeforeAll
    static void installProvider() {
        TestProvider.install();
    }

    @TempDir
    Path storage;

    private static void assertResourceAcceptAppWired(StubLink link) {
        assertEquals(RNSLink.RESOURCE_ACCEPT_APP, link.getLastResourceStrategy(),
                "setResourceStrategy(RNSLink.RESOURCE_ACCEPT_APP) must run on the link");
        Function<RNSResourceAdvertisement, Boolean> cb = link.getLastResourceCallback();
        assertNotNull(cb, "setResourceCallback must run on the link");
        assertTrue(cb.apply(null), "accept callback must accept");
    }

    @Test
    @DisplayName("delivery links are wired for inbound resource acceptance")
    void deliveryLinkWiresResourceAcceptance() throws Exception {
        LXMRouter router = new LXMRouter(new StubIdentity(), storage.resolve("delivery").toString());
        try {
            StubLink link = new StubLink();
            Method m = LXMRouter.class.getDeclaredMethod("deliveryLinkEstablished", RNSLink.class);
            m.setAccessible(true);
            m.invoke(router, link);
            assertResourceAcceptAppWired(link);
        } finally {
            router.stop();
        }
    }

    @Test
    @DisplayName("propagation links are wired for inbound resource acceptance")
    void propagationLinkWiresResourceAcceptance() throws Exception {
        LXMRouter router = new LXMRouter(new StubIdentity(), storage.resolve("propagation").toString());
        try {
            StubLink link = new StubLink();
            Method m = LXMRouter.class.getDeclaredMethod("propagationLinkEstablished", RNSLink.class);
            m.setAccessible(true);
            m.invoke(router, link);
            assertResourceAcceptAppWired(link);
        } finally {
            router.stop();
        }
    }

    @Test
    @DisplayName("pending and closed links reject synthesized resources")
    void nonActiveLinksRejectResources() {
        StubLink pending = new StubLink();
        pending.setStatus(RNSLink.PENDING);
        StubLink closed = new StubLink();
        closed.setStatus(RNSLink.CLOSED);
        StubLink active = new StubLink();

        LXMessage pendingMsg = oversizeDirectToLink(pending);
        assertThrows(IllegalStateException.class, pendingMsg::send, "PENDING link must reject resources");

        LXMessage closedMsg = oversizeDirectToLink(closed);
        assertThrows(IllegalStateException.class, closedMsg::send, "CLOSED link must reject resources");

        LXMessage activeMsg = oversizeDirectToLink(active);
        // the stub provider does not wire a real recipient: an ACTIVE link must NOT be
        // rejected on the resource path — it reaches createResource (UnsupportedOperationException).
        assertThrows(UnsupportedOperationException.class, activeMsg::send,
                "an ACTIVE link must not be rejected on the resource path");
    }

    private static LXMessage oversizeDirectToLink(StubLink link) {
        byte[] body = new byte[LXMessage.LINK_PACKET_MAX_CONTENT + 16];
        LXMessage msg = new LXMessage(new StubDestination(new StubIdentity(), RNSDestination.LINK),
                new StubDestination(new StubIdentity()), new String(body), "", null, LXMessage.DIRECT,
                null, null, null, false);
        msg.pack();
        msg.setDeliveryDestination(new StubDestination(new StubIdentity(), RNSDestination.LINK).withUnderlyingLink(link));
        return msg;
    }
}
