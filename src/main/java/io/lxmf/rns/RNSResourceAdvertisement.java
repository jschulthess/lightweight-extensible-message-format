package io.lxmf.rns;

/** An inbound resource announcement on a link (Python ``RNS.ResourceAdvertisement``). */
public interface RNSResourceAdvertisement {

    /** Total size of the announced resource payload, in bytes. */
    long getDataSize();

    /** Number of parts the resource transfer will be split into. */
    int getParts();

    /** Whether the resource payload was compressed by the sender. */
    boolean isCompressed();

    /** Link the resource was announced on. */
    RNSLink getLink();

    /** 16-byte resource hash, or null when unavailable. */
    byte[] getHash();
}
