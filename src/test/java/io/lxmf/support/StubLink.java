package io.lxmf.support;

import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSIdentity;
import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSLinkRequestReceipt;
import io.lxmf.rns.RNSResource;

import java.util.function.Consumer;

/** Minimal active {@link RNSLink} for unit tests; records nothing on the wire. */
public final class StubLink implements RNSLink {

    private int status = ACTIVE;
    private final byte[] linkId = new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };

    public void setStatus(int status) {
        this.status = status;
    }

    @Override
    public int getStatus() {
        return status;
    }

    @Override
    public byte[] getLinkId() {
        return linkId;
    }

    @Override
    public double noDataFor() {
        return 0;
    }

    @Override
    public double getEstablishmentRate() {
        return 0;
    }

    @Override
    public void teardown() {
        status = CLOSED;
    }

    @Override
    public void identify(RNSIdentity identity) {}

    @Override
    public void request(String path, Object data,
                        Consumer<RNSLinkRequestReceipt> responseCallback,
                        Consumer<RNSLinkRequestReceipt> failedCallback) {}

    @Override
    public void request(String path, Object data,
                        Consumer<RNSLinkRequestReceipt> responseCallback,
                        Consumer<RNSLinkRequestReceipt> failedCallback,
                        Consumer<RNSLinkRequestReceipt> progressCallback) {}

    @Override
    public RNSResource sendResource(byte[] data,
                                    Consumer<RNSResource> callback,
                                    Consumer<RNSResource> progressCallback,
                                    boolean autoCompress) {
        throw new UnsupportedOperationException("sendResource not supported in tests");
    }

    @Override
    public void setPacketCallback(RNSDestination.PacketCallback callback) {}

    @Override
    public void setResourceStartCallback(ResourceStartCallback callback) {}

    @Override
    public RNSDestination asDestination() {
        throw new UnsupportedOperationException("asDestination not supported in tests");
    }
}
