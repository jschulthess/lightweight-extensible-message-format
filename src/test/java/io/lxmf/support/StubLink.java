package io.lxmf.support;

import io.lxmf.rns.RNS;
import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSIdentity;
import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSLinkRequestReceipt;
import io.lxmf.rns.RNSResource;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.LongPredicate;

/** An active {@link RNSLink} that records what is sent over it. */
public final class StubLink implements RNSLink {

    public final List<StubPacket>   packets   = new CopyOnWriteArrayList<>();
    public final List<StubResource> resources = new CopyOnWriteArrayList<>();

    public RNSDestination.PacketCallback packetCallback;
    public ResourceStartCallback resourceStartCallback;
    /** Null until the code under test accepts resources. */
    public LongPredicate resourceFilter;

    private final byte[] linkId = RNS.randomBytes(16);
    private volatile int status = ACTIVE;

    @Override public int getStatus()                 { return status; }
    @Override public byte[] getLinkId()              { return linkId; }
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
        throw new UnsupportedOperationException("request not supported in tests");
    }

    @Override
    public RNSResource sendResource(byte[] data, Consumer<RNSResource> callback,
                                    Consumer<RNSResource> progressCallback, boolean autoCompress) {
        throw new UnsupportedOperationException("sendResource not supported in tests");
    }

    @Override public void setPacketCallback(RNSDestination.PacketCallback callback) { packetCallback = callback; }
    @Override public void setResourceStartCallback(ResourceStartCallback callback)  { resourceStartCallback = callback; }
    @Override public void acceptResources(LongPredicate sizeFilter)                 { resourceFilter = sizeFilter; }
    @Override public RNSDestination asDestination()                                 { return new StubDestination(this); }
}
