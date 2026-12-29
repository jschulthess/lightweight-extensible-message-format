package io.lxmf.support;

import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSPacket;
import io.lxmf.rns.RNSPacketReceipt;

import java.util.function.Consumer;

/** A packet that also acts as its own receipt. */
public final class StubPacket implements RNSPacket, RNSPacketReceipt {

    public final byte[] data;
    public volatile int proofs = 0;

    private final RNSDestination destination;
    private volatile Consumer<RNSPacketReceipt> delivered;
    private volatile Consumer<RNSPacketReceipt> timedOut;

    public StubPacket(RNSDestination destination, byte[] data) {
        this.destination = destination;
        this.data = data;
    }

    public void confirmDelivery() { delivered.accept(this); }
    public void timeOut()         { timedOut.accept(this); }
    public boolean isSent()       { return delivered != null; }

    @Override public RNSPacketReceipt send()      { return this; }
    @Override public void prove()                 { proofs++; }
    @Override public byte[] getRatchetId()        { return null; }
    @Override public byte[] getDestinationHash()  { return destination.getHash(); }
    @Override public int getDestinationType()     { return destination.getType(); }
    @Override public RNSDestination getDestination() { return destination; }
    @Override public void setDeliveryCallback(Consumer<RNSPacketReceipt> callback) { delivered = callback; }
    @Override public void setTimeoutCallback(Consumer<RNSPacketReceipt> callback)  { timedOut = callback; }
}
