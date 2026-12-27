package io.lxmf.rns.impl;

import io.lxmf.rns.RNSLink;
import io.lxmf.rns.RNSResourceAdvertisement;
import io.reticulum.resource.ResourceAdvertisement;

import java.util.Arrays;

/** Wraps a native {@link ResourceAdvertisement} as an {@link RNSResourceAdvertisement}. */
public final class ResourceAdvertisementAdapter implements RNSResourceAdvertisement {

    private final ResourceAdvertisement advertisement;

    public ResourceAdvertisementAdapter(ResourceAdvertisement advertisement) {
        this.advertisement = advertisement;
    }

    /** Returns the underlying native advertisement. */
    public ResourceAdvertisement getNative() {
        return advertisement;
    }

    @Override
    public long getDataSize() {
        return advertisement.getDataSize();
    }

    @Override
    public int getParts() {
        return advertisement.getParts();
    }

    @Override
    public boolean isCompressed() {
        return advertisement.isCompressed();
    }

    @Override
    public RNSLink getLink() {
        io.reticulum.link.Link link = advertisement.getLink();
        return link != null ? new LinkAdapter(link) : null;
    }

    @Override
    public byte[] getHash() {
        return advertisement.getHash();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ResourceAdvertisementAdapter)) return false;
        ResourceAdvertisementAdapter that = (ResourceAdvertisementAdapter) o;
        return Arrays.equals(advertisement.getHash(), that.advertisement.getHash());
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(advertisement.getHash());
    }
}
