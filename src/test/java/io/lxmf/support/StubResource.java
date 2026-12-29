package io.lxmf.support;

import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSResource;

import java.util.function.Consumer;

/** A resource transfer that concludes when the test says so. */
public final class StubResource implements RNSResource {

    private final byte[] data;
    private final RNSLink link;
    private Consumer<RNSResource> concluded;
    private int status;

    public StubResource(byte[] data, RNSLink link, Consumer<RNSResource> concluded) {
        this.data = data;
        this.link = link;
        this.concluded = concluded;
    }

    public void conclude(int status) {
        this.status = status;
        concluded.accept(this);
    }

    public boolean cancelled;

    @Override public void cancel()          { cancelled = true; }
    @Override public int getStatus()        { return status; }
    @Override public RNSLink getLink()      { return link; }
    @Override public double getProgress()   { return 0; }
    @Override public long getTransferSize() { return data.length; }
    @Override public long getDataSize()     { return data.length; }
    @Override public byte[] getData()       { return data; }
    @Override public void setConcludedCallback(Consumer<RNSResource> callback) { concluded = callback; }
}
