package io.lxmf.rns.impl;

import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSIdentity;
import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSLinkRequestReceipt;
import io.lxmf.rns.RNSResource;
import io.lxmf.rns.RNSResourceAdvertisement;
import io.reticulum.link.Link;
import io.reticulum.link.LinkStatus;
import io.reticulum.resource.Resource;
import io.reticulum.resource.ResourceStrategy;

import java.time.Duration;
import java.time.Instant;
import java.util.function.Consumer;
import java.util.function.Function;

/** Wraps a native {@link Link} as an {@link RNSLink}. */
public final class LinkAdapter implements RNSLink {

    /** RESPONSE_MAX_GRACE_TIME * 1.125 in the Python reference. */
    private static final long RESPONSE_GRACE_MS = 11_250;

    private final Link link;

    public LinkAdapter(Link link) {
        this.link = link;
    }

    /** Returns the underlying native Link. */
    public Link getNative() {
        return link;
    }

    @Override
    public int getStatus() {
        LinkStatus s = link.getStatus();
        if (s == null) return PENDING;
        switch (s) {
            case ACTIVE: return ACTIVE;
            case CLOSED: return CLOSED;
            // STALE is still usable; treat as ACTIVE until it transitions to CLOSED
            case STALE:  return ACTIVE;
            default:     return PENDING; // PENDING, HANDSHAKE
        }
    }

    @Override
    public byte[] getLinkId() {
        return link.getLinkId();
    }

    @Override
    public RNSIdentity getRemoteIdentity() {
        return link.getRemoteIdentity() != null ? new IdentityAdapter(link.getRemoteIdentity()) : null;
    }

    @Override
    public double noDataFor() {
        // The native noDataFor() is in milliseconds and fails before the link has carried data
        Instant since = link.getLastData() != null ? link.getLastData() : link.getActivatedAt();
        return since != null ? Duration.between(since, Instant.now()).toMillis() / 1000.0 : 0;
    }

    @Override
    public double getEstablishmentRate() {
        return (double) link.getEstablishmentRate();
    }

    @Override
    public void teardown() {
        link.teardown();
    }

    @Override
    public void identify(RNSIdentity identity) {
        link.identify(((IdentityAdapter) identity).getNative());
    }

    @Override
    public void request(String path, Object data,
                        Consumer<RNSLinkRequestReceipt> responseCallback,
                        Consumer<RNSLinkRequestReceipt> failedCallback) {
        request(path, data, responseCallback, failedCallback, null);
    }

    @Override
    public void request(String path, Object data,
                        Consumer<RNSLinkRequestReceipt> responseCallback,
                        Consumer<RNSLinkRequestReceipt> failedCallback,
                        Consumer<RNSLinkRequestReceipt> progressCallback) {
        byte[] encoded;
        try {
            encoded = MsgPackHelper.pack(data);
        } catch (Exception e) {
            if (failedCallback != null) failedCallback.accept(null);
            return;
        }

        Consumer<io.reticulum.link.RequestReceipt> nativeResponse = responseCallback != null
                ? r -> responseCallback.accept(new RequestReceiptAdapter(r)) : null;
        Consumer<io.reticulum.link.RequestReceipt> nativeFailed = failedCallback != null
                ? r -> failedCallback.accept(new RequestReceiptAdapter(r)) : null;
        Consumer<io.reticulum.link.RequestReceipt> nativeProgress = progressCallback != null
                ? r -> progressCallback.accept(new RequestReceiptAdapter(r)) : null;

        // The native default for a null timeout throws, so apply the reference's default here
        long timeout = link.getRtt() * link.getTrafficTimeoutFactor() + RESPONSE_GRACE_MS;
        link.request(path, encoded, nativeResponse, nativeFailed, nativeProgress, timeout);
    }

    @Override
    public RNSResource sendResource(byte[] data,
                                    Consumer<RNSResource> callback,
                                    Consumer<RNSResource> progressCallback,
                                    boolean autoCompress) {
        Consumer<Resource> nativeCb = callback != null
                ? r -> callback.accept(new ResourceAdapter(r)) : null;
        Consumer<Resource> nativeProg = progressCallback != null
                ? r -> progressCallback.accept(new ResourceAdapter(r)) : null;
        Resource resource = new Resource(data, link, nativeCb, nativeProg,
                null, false, null, autoCompress, null, true);
        return new ResourceAdapter(resource);
    }

    @Override
    public void setPacketCallback(RNSDestination.PacketCallback callback) {
        link.setPacketCallback((data, packet) ->
                callback.onPacket(data, new PacketAdapter(packet)));
    }

    @Override
    public void setResourceStartCallback(ResourceStartCallback callback) {
        link.setResourceStartedCallback(resource ->
                callback.onResourceStart(new ResourceAdapter(resource)));
    }

    @Override
    public void setResourceStrategy(int strategy) {
        io.reticulum.resource.ResourceStrategy[] values = io.reticulum.resource.ResourceStrategy.values();
        if (strategy < 0 || strategy >= values.length) {
            throw new IllegalArgumentException("resource strategy " + strategy + " is not a native ResourceStrategy ordinal");
        }
        link.setResourceStrategy(values[strategy]);
    }

    @Override
    public void setResourceCallback(Function<RNSResourceAdvertisement, Boolean> callback) {
        link.setResourceCallback(callback == null ? null : ad -> callback.apply(ad != null ? new ResourceAdvertisementAdapter(ad) : null));
    }

    @Override
    public RNSDestination asDestination() {
        return new LinkAsDestinationAdapter(link);
    }
}
