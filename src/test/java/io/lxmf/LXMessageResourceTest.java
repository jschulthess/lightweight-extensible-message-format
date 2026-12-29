package io.lxmf;

import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSResource;
import io.lxmf.support.StubDestination;
import io.lxmf.support.StubIdentity;
import io.lxmf.support.StubLink;
import io.lxmf.support.StubResource;
import io.lxmf.support.TestProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression tests for outbound resource transfers (LXMessage.asResource).
 * Python's LXMessage.__as_resource passes the active link to RNS.Resource;
 * the Java port must resolve the same link from deliveryDestination.
 */
@DisplayName("LXMessage outbound resources")
class LXMessageResourceTest {

    private static TestProvider provider;
    private static StubIdentity sourceIdentity;
    private static StubIdentity destIdentity;

    @BeforeAll
    static void setup() {
        provider = TestProvider.install();
        sourceIdentity = new StubIdentity();
        destIdentity = new StubIdentity();
        provider.remember(sourceIdentity);
        provider.remember(destIdentity);
    }

    @Test
    @DisplayName("DIRECT message over link packet limit transfers packed bytes on the active link")
    void directResourceUsesDeliveryLink() {
        StubLink link = new StubLink();
        AtomicReference<TestProvider.ResourceCall> call = new AtomicReference<>();
        provider.setResourceHandler(resourceCall -> call.set(resourceCall));
        try {
            StubDestination source = new StubDestination(sourceIdentity);
            StubDestination destination = new StubDestination(destIdentity);
            String body = "x".repeat(LXMessage.LINK_PACKET_MAX_CONTENT + 16);
            LXMessage msg = new LXMessage(destination, source, body, "", null,
                    LXMessage.DIRECT, null, null, null, false);
            msg.pack();
            msg.setDeliveryDestination(new StubDestination(destIdentity, RNSDestination.LINK)
                    .withUnderlyingLink(link));
            AtomicReference<LXMessage> delivered = new AtomicReference<>();
            msg.registerDeliveryCallback(delivered::set);

            msg.send();

            assertEquals(LXMessage.RESOURCE, msg.representation);
            assertNotNull(call.get(), "send() must call RNS.createResource");
            assertSame(link, call.get().link, "resource must use the delivery link");
            assertArrayEquals(msg.packed, call.get().data);
            assertEquals(LXMessage.SENDING, msg.getState());

            ((StubResource) call.get().resource).conclude(RNSResource.COMPLETE);
            assertSame(msg, delivered.get());
            assertEquals(LXMessage.DELIVERED, msg.getState());
        } finally {
            provider.setResourceHandler(null);
        }
    }

    @Test
    @DisplayName("PROPAGATED message over link packet limit transfers propagation bundle")
    void propagatedResourceUsesDeliveryLink() {
        StubLink link = new StubLink();
        AtomicReference<TestProvider.ResourceCall> call = new AtomicReference<>();
        provider.setResourceHandler(resourceCall -> call.set(resourceCall));
        try {
            StubDestination source = new StubDestination(sourceIdentity);
            StubDestination destination = new StubDestination(destIdentity);
            String body = "y".repeat(LXMessage.LINK_PACKET_MAX_CONTENT + 16);
            LXMessage msg = new LXMessage(destination, source, body, "", null,
                    LXMessage.PROPAGATED, null, null, null, false);
            msg.pack();
            msg.setDeliveryDestination(new StubDestination(destIdentity, RNSDestination.LINK)
                    .withUnderlyingLink(link));
            AtomicReference<LXMessage> propagated = new AtomicReference<>();
            msg.registerDeliveryCallback(propagated::set);

            msg.send();

            assertEquals(LXMessage.RESOURCE, msg.representation);
            assertNotNull(call.get());
            assertSame(link, call.get().link);
            assertArrayEquals(msg.propagationPacked, call.get().data);

            ((StubResource) call.get().resource).conclude(RNSResource.COMPLETE);
            assertSame(msg, propagated.get());
            assertEquals(LXMessage.SENT, msg.getState());
        } finally {
            provider.setResourceHandler(null);
        }
    }

    @Test
    @DisplayName("non-link delivery destination fails explicitly instead of NPE")
    void nonLinkDestinationFailsExplicitly() {
        StubDestination source = new StubDestination(sourceIdentity);
        StubDestination destination = new StubDestination(destIdentity);
        LXMessage msg = new LXMessage(destination, source,
                "z".repeat(LXMessage.LINK_PACKET_MAX_CONTENT + 16), "", null,
                LXMessage.DIRECT, null, null, null, false);
        msg.pack();
        msg.setDeliveryDestination(destination);

        IllegalStateException failure = assertThrows(IllegalStateException.class, msg::send);
        assertTrue(failure.getMessage().contains("not a link"));
    }

    @Test
    @DisplayName("inactive link is rejected before resource creation")
    void inactiveLinkIsRejected() {
        StubLink link = new StubLink();
        link.setStatus(StubLink.CLOSED);
        AtomicReference<TestProvider.ResourceCall> call = new AtomicReference<>();
        provider.setResourceHandler(resourceCall -> call.set(resourceCall));
        try {
            StubDestination source = new StubDestination(sourceIdentity);
            StubDestination destination = new StubDestination(destIdentity);
            LXMessage msg = new LXMessage(destination, source,
                    "z".repeat(LXMessage.LINK_PACKET_MAX_CONTENT + 16), "", null,
                    LXMessage.DIRECT, null, null, null, false);
            msg.pack();
            msg.setDeliveryDestination(new StubDestination(destIdentity, RNSDestination.LINK)
                    .withUnderlyingLink(link));

            IllegalStateException failure = assertThrows(IllegalStateException.class, msg::send);
            assertTrue(failure.getMessage().contains("not active"));
            assertNull(call.get());
        } finally {
            provider.setResourceHandler(null);
        }
    }
}
