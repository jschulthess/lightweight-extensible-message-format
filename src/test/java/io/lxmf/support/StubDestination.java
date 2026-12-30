package io.lxmf.support;

import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSIdentity;
import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSRequestHandler;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Minimal {@link RNSDestination} backed by a {@link RNSIdentity} for unit tests.
 * Signing delegates to the identity; encryption is a no-op pass-through.
 */
public final class StubDestination implements RNSDestination {

    private String displayName;
    private Double stampCost;
    public Double linkCost;
    private RNSLink link;

    /** Callbacks registered by the code under test; invoke them to simulate inbound traffic. */
    public PacketCallback packetCallback;
    public Consumer<RNSLink> linkEstablishedCallback;
    public final Map<String, RNSRequestHandler> requestHandlers = new HashMap<>();

    private final RNSIdentity identity;
    private final int type;

    public StubDestination(RNSIdentity identity) {
        this(identity, SINGLE);
    }

    public StubDestination(RNSIdentity identity, int type) {
        this.identity = identity;
        this.type = type;
    }

    /** A destination that sends over {@code link}. */
    StubDestination(RNSLink link) {
        this(null, LINK);
        this.link = link;
    }

    public StubDestination withUnderlyingLink(RNSLink link) {
        this.link = link;
        return this;
    }

    @Override
    public byte[] getHash() {
        return link != null ? link.getLinkId() : identity.getHash();
    }

    @Override
    public int getType() {
        return type;
    }

    @Override
    public int getDirection() {
        return IN;
    }

    @Override
    public void setLinkCost(double cost) {
        linkCost = cost;
    }

    @Override
    public byte[] encrypt(byte[] plaintext) {
        // Pass-through: no real encryption in tests
        return plaintext;
    }

    @Override
    public byte[] getLatestRatchetId() {
        return null;
    }

    @Override
    public void enableRatchets(String ratchetPath) {
        // no-op
    }

    @Override
    public void enforceRatchets() {
        // no-op
    }

    @Override
    public void announce(byte[] appData, Object attachedInterface) {
        // no-op
    }

    @Override
    public void setDefaultAppData(Supplier<byte[]> supplier) {
        // no-op
    }

    @Override
    public String getDisplayName() {
        return displayName;
    }

    @Override
    public void setDisplayName(String name) {
        displayName = name;
    }

    @Override
    public Double getStampCost() {
        return stampCost;
    }

    @Override
    public void setStampCost(Double cost) {
        stampCost = cost;
    }

    @Override
    public void setPacketCallback(PacketCallback callback) {
        packetCallback = callback;
    }

    @Override
    public void setLinkEstablishedCallback(Consumer<RNSLink> callback) {
        linkEstablishedCallback = callback;
    }

    @Override
    public void registerRequestHandler(String path, RNSRequestHandler handler,
                                       int allowPolicy, List<byte[]> allowedList) {
        requestHandlers.put(path, handler);
    }

    @Override
    public byte[] sign(byte[] data) {
        return identity.sign(data);
    }

    @Override
    public RNSIdentity getParentIdentity() {
        return identity;
    }

    @Override
    public void identify(RNSIdentity identity) {
        // no-op
    }

    @Override
    public byte[] getLinkId() {
        return link != null ? link.getLinkId() : null;
    }

    @Override
    public RNSLink getUnderlyingLink() {
        return link;
    }
}
