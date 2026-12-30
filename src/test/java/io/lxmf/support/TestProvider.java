package io.lxmf.support;

import io.lxmf.rns.RNSAnnounceHandler;
import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSIdentity;
import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSPacket;
import io.lxmf.rns.RNSProvider;
import io.lxmf.rns.RNSResource;
import io.lxmf.rns.RNS;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * Test-only {@link RNSProvider} that uses real Ed25519 crypto (via {@link StubIdentity})
 * but stubs out all network/transport operations.
 *
 * <p>Call {@link #install()} once from a {@code @BeforeAll} to wire up the provider
 * (idempotent: subsequent calls are no-ops).
 */
public final class TestProvider implements RNSProvider {

    /** The single installed instance; null until first {@link #install()} call. */
    private static volatile TestProvider instance = null;

    /** Identities remembered for recall during unpack. Keyed by 16-byte hash. */
    private final Map<ByteBuffer, RNSIdentity> identityStore = new ConcurrentHashMap<>();

    /** Links created through the provider, oldest first. */
    public final List<StubLink> links = new CopyOnWriteArrayList<>();

    /** Destinations created through the provider, oldest first. */
    public final List<StubDestination> destinations = new CopyOnWriteArrayList<>();

    /** Announce data returned by {@link #recallAppData(byte[])}. */
    public final Map<ByteBuffer, byte[]> appData = new ConcurrentHashMap<>();

    /** Whether paths to all destinations are known. */
    public volatile boolean pathsKnown = false;

    /** Optional handler for resource creation; null keeps the default failure. */
    private volatile java.util.function.Consumer<ResourceCall> resourceHandler = null;

    /** Captures the arguments of a {@link #createResource} call. */
    public static final class ResourceCall {
        public final byte[] data;
        public final RNSLink link;
        public final Consumer<RNSResource> callback;
        public final RNSResource resource;

        public ResourceCall(byte[] data, RNSLink link, Consumer<RNSResource> callback,
                            RNSResource resource) {
            this.data = data;
            this.link = link;
            this.callback = callback;
            this.resource = resource;
        }
    }

    /** Install a handler that receives every createResource call and returns its resource. */
    public void setResourceHandler(java.util.function.Consumer<ResourceCall> handler) {
        this.resourceHandler = handler;
    }

    /** Let messages be sent as resources, which are recorded on their {@link StubLink}. */
    public void recordResources() {
        setResourceHandler(call -> ((StubLink) call.link).resources.add((StubResource) call.resource));
    }

    // ── Public install API ────────────────────────────────────────────────────

    /**
     * Install a shared {@link TestProvider} as the RNS provider.
     * Idempotent — always returns the same singleton instance.
     *
     * @return the installed provider (same instance on every call)
     */
    public static TestProvider install() {
        synchronized (TestProvider.class) {
            if (instance == null) {
                instance = new TestProvider();
                RNS.initialize(instance);
            }
            return instance;
        }
    }

    // ── Identity store ────────────────────────────────────────────────────────

    /**
     * Register an identity so that {@link RNS#recallIdentity(byte[])} can find it.
     */
    public void remember(RNSIdentity identity) {
        identityStore.put(ByteBuffer.wrap(identity.getHash()), identity);
    }

    // ── RNSProvider implementation ────────────────────────────────────────────

    @Override
    public void log(String message, int level) {
        System.out.println("[TEST-RNS L" + level + "] " + message);
    }

    @Override
    public void traceException(Exception e) {
        // no-op in tests
    }

    @Override
    public void panic() {
        throw new RuntimeException("TestProvider.panic() called");
    }

    @Override
    public RNSIdentity createIdentity() {
        return new StubIdentity();
    }

    @Override
    public RNSIdentity recallIdentity(byte[] destinationHash) {
        return identityStore.get(ByteBuffer.wrap(destinationHash));
    }

    @Override
    public byte[] recallAppData(byte[] destinationHash) {
        return appData.get(ByteBuffer.wrap(destinationHash));
    }

    @Override
    public RNSDestination createDestination(RNSIdentity identity, int direction,
                                            int type, String... aspects) {
        StubDestination destination = new StubDestination(identity, type);
        destinations.add(destination);
        return destination;
    }

    @Override
    public RNSLink createLink(RNSDestination destination,
                              Consumer<RNSLink> establishedCallback,
                              Consumer<RNSLink> closedCallback) {
        StubLink link = new StubLink();
        links.add(link);
        return link;
    }

    @Override
    public RNSPacket createPacket(RNSDestination destination, byte[] data) {
        StubPacket packet = new StubPacket(destination, data);
        if (destination.getUnderlyingLink() instanceof StubLink)
            ((StubLink) destination.getUnderlyingLink()).packets.add(packet);
        return packet;
    }

    @Override
    public RNSResource createResource(byte[] data, RNSLink link,
                                      Consumer<RNSResource> callback,
                                      Consumer<RNSResource> progressCallback,
                                      boolean autoCompress) {
        java.util.function.Consumer<ResourceCall> handler = resourceHandler;
        if (handler == null) {
            throw new UnsupportedOperationException("createResource not supported in tests");
        }
        RNSResource resource = new StubResource(link, data, callback, progressCallback, autoCompress);
        handler.accept(new ResourceCall(data, link, callback, resource));
        return resource;
    }

    @Override
    public void registerAnnounceHandler(RNSAnnounceHandler handler) {
        // no-op
    }

    @Override
    public boolean hasPath(byte[] destinationHash) {
        return pathsKnown;
    }

    @Override
    public void requestPath(byte[] destinationHash) {
        // no-op
    }

    @Override
    public int hopsTo(byte[] destinationHash) {
        return 0;
    }
}
