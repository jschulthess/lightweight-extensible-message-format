package io.lxmf.support;

import io.lxmf.rns.RNS;
import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSIdentity;
import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSLinkRequestReceipt;
import io.lxmf.rns.RNSResource;
import io.lxmf.rns.RNSResourceAdvertisement;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Function;

/** An active {@link RNSLink} that records what is sent over it. */
public final class StubLink implements RNSLink {

    public final List<StubPacket>   packets   = new CopyOnWriteArrayList<>();
    public final List<StubResource> resources = new CopyOnWriteArrayList<>();

    public final List<Request>      requests  = new CopyOnWriteArrayList<>();

    /** Identity that the remote end has presented. */
    public RNSIdentity remoteIdentity;

    public RNSDestination.PacketCallback packetCallback;
    public ResourceStartCallback resourceStartCallback;
    private int lastResourceStrategy = RESOURCE_ACCEPT_NONE;
    private Function<RNSResourceAdvertisement, Boolean> resourceCallback;

    public void setStatus(int status) { this.status = status; }

    /** Strategy last passed to {@link #setResourceStrategy(int)}; NONE before any call. */
    public int getLastResourceStrategy() { return lastResourceStrategy; }

    /** Accept-callback last passed to {@link #setResourceCallback}; null before any call. */
    public Function<RNSResourceAdvertisement, Boolean> getLastResourceCallback() { return resourceCallback; }

    /** Whether the code under test accepts an inbound resource of this size. */
    public boolean accepts(long size) {
        return lastResourceStrategy == RESOURCE_ACCEPT_APP && resourceCallback.apply(new RNSResourceAdvertisement() {
            @Override public long getDataSize()     { return size; }
            @Override public int getParts()         { return 1; }
            @Override public boolean isCompressed() { return false; }
            @Override public RNSLink getLink()      { return StubLink.this; }
            @Override public byte[] getHash()       { return null; }
        });
    }

    /** A request sent over the link, which the test answers. */
    public static final class Request {
        public final String path;
        public final Object data;
        private final Consumer<RNSLinkRequestReceipt> callback;

        Request(String path, Object data, Consumer<RNSLinkRequestReceipt> callback) {
            this.path = path;
            this.data = data;
            this.callback = callback;
        }

        public void respond(Object response) {
            callback.accept(new RNSLinkRequestReceipt() {
                @Override public Object getResponse()  { return response; }
                @Override public RNSLink getLink()     { return null; }
                @Override public double getProgress()  { return 1; }
            });
        }
    }

    private final byte[] linkId = RNS.randomBytes(16);
    private volatile int status = ACTIVE;

    @Override public int getStatus()                 { return status; }
    @Override public byte[] getLinkId()              { return linkId; }
    @Override public RNSIdentity getRemoteIdentity() { return remoteIdentity; }
    @Override public double noDataFor()              { return 0; }
    @Override public double getEstablishmentRate()   { return 0; }
    @Override public void teardown()                 { status = CLOSED; }
    @Override public void identify(RNSIdentity identity) { }

    @Override
    public void request(String path, Object data, Consumer<RNSLinkRequestReceipt> response,
                        Consumer<RNSLinkRequestReceipt> failed) {
        request(path, data, response, failed, null);
    }

    @Override
    public void request(String path, Object data, Consumer<RNSLinkRequestReceipt> response,
                        Consumer<RNSLinkRequestReceipt> failed, Consumer<RNSLinkRequestReceipt> progress) {
        requests.add(new Request(path, data, response));
    }

    @Override
    public RNSResource sendResource(byte[] data, Consumer<RNSResource> callback,
                                    Consumer<RNSResource> progressCallback, boolean autoCompress) {
        StubResource resource = new StubResource(data, this, callback);
        resources.add(resource);
        return resource;
    }

    @Override public void setPacketCallback(RNSDestination.PacketCallback callback) { packetCallback = callback; }
    @Override public void setResourceStartCallback(ResourceStartCallback callback)  { resourceStartCallback = callback; }
    @Override public void setResourceStrategy(int strategy) { lastResourceStrategy = strategy; }
    @Override public void setResourceCallback(Function<RNSResourceAdvertisement, Boolean> callback) { resourceCallback = callback; }
    @Override public RNSDestination asDestination()                                 { return new StubDestination(this); }
}
