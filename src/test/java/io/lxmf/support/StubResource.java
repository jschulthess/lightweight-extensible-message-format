package io.lxmf.support;

import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSResource;

import java.util.function.Consumer;

/** Minimal {@link RNSResource} carrying the callback registered by LXMessage.send(). */
public final class StubResource implements RNSResource {

    private final RNSLink link;
    private final byte[] data;
    private final Consumer<RNSResource> callback;
    private Consumer<RNSResource> concludedCallback;
    private int status = COMPLETE;

    public StubResource(RNSLink link, byte[] data, Consumer<RNSResource> callback,
                        Consumer<RNSResource> progressCallback, boolean autoCompress) {
        this.link = link;
        this.data = data;
        this.callback = callback;
    }

    public boolean cancelled;

    /** An inbound resource, or an outbound one with a callback for its conclusion. */
    public StubResource(byte[] data, RNSLink link, Consumer<RNSResource> callback) {
        this(link, data, callback, null, false);
    }

    @Override
    public void cancel() {
        cancelled = true;
    }

    public void conclude(int status) {
        this.status = status;
        if (callback != null) callback.accept(this);
        if (concludedCallback != null) concludedCallback.accept(this);
    }

    @Override
    public int getStatus() {
        return status;
    }

    @Override
    public RNSLink getLink() {
        return link;
    }

    @Override
    public double getProgress() {
        return 1.0;
    }

    @Override
    public long getTransferSize() {
        return data.length;
    }

    @Override
    public long getDataSize() {
        return data.length;
    }

    @Override
    public byte[] getData() {
        return data;
    }

    @Override
    public void setConcludedCallback(Consumer<RNSResource> callback) {
        this.concludedCallback = callback;
    }
}
