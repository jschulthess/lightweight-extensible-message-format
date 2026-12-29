package io.lxmf;

import io.lxmf.rns.RNS;
import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * LXMF constants and wire-level helper functions.
 *
 * <p>Field-type constants, audio modes, renderer specs, propagation-node metadata tags, and
 * supported-functionality codes match the Python reference implementation exactly, ensuring
 * binary interoperability.
 */
public final class LXMF {

    public static final String VERSION  = "0.9.6";
    public static final String APP_NAME = "lxmf";
    /** Implementation name included in propagation-node announces. */
    public static final String IMPL_NAME = "lxmf-java";

    private LXMF() {}

    // ── Core message field types ──────────────────────────────────────────────

    public static final int FIELD_EMBEDDED_LXMS    = 0x01;
    public static final int FIELD_TELEMETRY        = 0x02;
    public static final int FIELD_TELEMETRY_STREAM = 0x03;
    public static final int FIELD_ICON_APPEARANCE  = 0x04;
    public static final int FIELD_FILE_ATTACHMENTS = 0x05;
    public static final int FIELD_IMAGE            = 0x06;
    public static final int FIELD_AUDIO            = 0x07;
    public static final int FIELD_THREAD           = 0x08;
    public static final int FIELD_COMMANDS         = 0x09;
    public static final int FIELD_RESULTS          = 0x0A;
    public static final int FIELD_GROUP            = 0x0B;
    public static final int FIELD_TICKET           = 0x0C;
    public static final int FIELD_EVENT            = 0x0D;
    public static final int FIELD_RNR_REFS         = 0x0E;
    public static final int FIELD_RENDERER         = 0x0F;

    /** Bytes: full hash of the message being replied to. */
    public static final int FIELD_REPLY_TO         = 0x30;
    /** Bytes: quoted content, UTF-8 encoded. */
    public static final int FIELD_REPLY_QUOTE      = 0x31;
    /** Map keyed by {@link #REACTION_TO} and {@link #REACTION_CONTENT}. */
    public static final int FIELD_REACTION         = 0x40;
    /** Map keyed by {@link #COMMENT_FOR}. */
    public static final int FIELD_COMMENT          = 0x41;
    /** Map keyed by {@link #CONTINUATION_OF}. */
    public static final int FIELD_CONTINUATION     = 0x42;

    public static final int FIELD_CUSTOM_TYPE      = 0xFB;
    public static final int FIELD_CUSTOM_DATA      = 0xFC;
    public static final int FIELD_CUSTOM_META      = 0xFD;
    public static final int FIELD_NON_SPECIFIC     = 0xFE;
    public static final int FIELD_DEBUG            = 0xFF;

    // ── Audio modes for FIELD_AUDIO ───────────────────────────────────────────

    public static final int AM_CODEC2_450PWB  = 0x01;
    public static final int AM_CODEC2_450     = 0x02;
    public static final int AM_CODEC2_700C    = 0x03;
    public static final int AM_CODEC2_1200    = 0x04;
    public static final int AM_CODEC2_1300    = 0x05;
    public static final int AM_CODEC2_1400    = 0x06;
    public static final int AM_CODEC2_1600    = 0x07;
    public static final int AM_CODEC2_2400    = 0x08;
    public static final int AM_CODEC2_3200    = 0x09;

    public static final int AM_OPUS_OGG       = 0x10;
    public static final int AM_OPUS_LBW       = 0x11;
    public static final int AM_OPUS_MBW       = 0x12;
    public static final int AM_OPUS_PTT       = 0x13;
    public static final int AM_OPUS_RT_HDX    = 0x14;
    public static final int AM_OPUS_RT_FDX    = 0x15;
    public static final int AM_OPUS_STANDARD  = 0x16;
    public static final int AM_OPUS_HQ        = 0x17;
    public static final int AM_OPUS_BROADCAST = 0x18;
    public static final int AM_OPUS_LOSSLESS  = 0x19;

    public static final int AM_CUSTOM         = 0xFF;

    // ── Message renderer specifications for FIELD_RENDERER ───────────────────

    public static final int RENDERER_PLAIN    = 0x00;
    public static final int RENDERER_MICRON   = 0x01;
    public static final int RENDERER_MARKDOWN = 0x02;
    public static final int RENDERER_BBCODE   = 0x03;

    // ── Map keys for FIELD_REACTION, FIELD_COMMENT and FIELD_CONTINUATION ─────

    /** Bytes: full hash of the message being reacted to. */
    public static final int REACTION_TO       = 0x00;
    /** Bytes: reaction content, UTF-8 encoded. */
    public static final int REACTION_CONTENT  = 0x01;
    /** Bytes: full hash of the message being commented on. */
    public static final int COMMENT_FOR       = 0x00;
    /** Bytes: full hash of the message being continued. */
    public static final int CONTINUATION_OF   = 0x00;

    // ── Propagation-node metadata field keys ──────────────────────────────────

    public static final int PN_META_VERSION       = 0x00;
    public static final int PN_META_NAME          = 0x01;
    public static final int PN_META_SYNC_STRATUM  = 0x02;
    public static final int PN_META_SYNC_THROTTLE = 0x03;
    public static final int PN_META_AUTH_BAND     = 0x04;
    public static final int PN_META_UTIL_PRESSURE = 0x05;
    public static final int PN_META_IMPL_NAME     = 0xFE;
    public static final int PN_META_CUSTOM        = 0xFF;

    // ── Supported-functionality codes ─────────────────────────────────────────

    public static final int SF_COMPRESSION = 0x00;

    // ── Helper functions ──────────────────────────────────────────────────────

    /**
     * Extract a display name from LXMF delivery announce app_data.
     * Handles both the legacy (raw UTF-8) and v0.5.0+ (msgpack list) formats.
     */
    public static String displayNameFromAppData(byte[] appData) {
        if (appData == null || appData.length == 0) return null;
        try {
            int first = appData[0] & 0xFF;
            if ((first >= 0x90 && first <= 0x9f) || first == 0xdc) {
                // v0.5.0+ format: [display_name_bytes, stamp_cost, ...]
                try (MessageUnpacker up = MessagePack.newDefaultUnpacker(appData)) {
                    int size = up.unpackArrayHeader();
                    if (size < 1) return null;
                    if (up.getNextFormat() == org.msgpack.core.MessageFormat.NIL) {
                        up.unpackNil();
                        return null;
                    }
                    byte[] dn = up.readPayload(up.unpackBinaryHeader());
                    return new String(dn, java.nio.charset.StandardCharsets.UTF_8).replace("\0", "").trim();
                }
            } else {
                return new String(appData, java.nio.charset.StandardCharsets.UTF_8);
            }
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Extract the stamp cost from LXMF delivery announce app_data.
     * Returns null if not present or on parse error.
     *
     * <p>Element 1 is the cost rounded up to an integer. Nodes that support fractional costs add
     * the exact cost as element 3, which takes precedence.
     */
    public static Double stampCostFromAppData(byte[] appData) {
        if (appData == null || appData.length == 0) return null;
        try {
            int first = appData[0] & 0xFF;
            if ((first >= 0x90 && first <= 0x9f) || first == 0xdc) {
                try (MessageUnpacker up = MessagePack.newDefaultUnpacker(appData)) {
                    int size = up.unpackArrayHeader();
                    if (size < 2) return null;
                    // skip element 0 (display name)
                    up.skipValue();
                    Object cost = LXMessage.unpackAnyValue(up);
                    if (size > 3) {
                        up.skipValue(); // supported functionality
                        Object exact = LXMessage.unpackAnyValue(up);
                        if (exact instanceof Number) cost = exact;
                    }
                    return cost instanceof Number ? ((Number) cost).doubleValue() : null;
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    /**
     * Whether the peer that sent this announce supports transparent payload compression.
     * Defaults to true when the announce lacks a functionality list.
     */
    public static boolean compressionSupportFromAppData(byte[] appData) {
        if (appData == null || appData.length == 0) return false;
        try {
            int first = appData[0] & 0xFF;
            if ((first >= 0x90 && first <= 0x9f) || first == 0xdc) {
                try (MessageUnpacker up = MessagePack.newDefaultUnpacker(appData)) {
                    int size = up.unpackArrayHeader();
                    if (size < 3) return true;
                    up.skipValue(); // display name
                    up.skipValue(); // stamp cost
                    // element 2: list of supported functionality codes
                    if (up.getNextFormat() == org.msgpack.core.MessageFormat.NIL) return true;
                    int fSize = up.unpackArrayHeader();
                    for (int i = 0; i < fSize; i++) {
                        if (up.unpackInt() == SF_COMPRESSION) return true;
                    }
                    return false;
                }
            } else {
                return true;
            }
        } catch (Exception e) {
            return true;
        }
    }

    /**
     * Extract the human-readable name from a propagation-node announce payload.
     */
    public static String pnNameFromAppData(byte[] appData) {
        PnAnnounce announce = parsePnAnnounce(appData);
        Object name = announce != null ? announce.metadata.get(PN_META_NAME) : null;
        return name instanceof byte[]
                ? new String((byte[]) name, java.nio.charset.StandardCharsets.UTF_8) : null;
    }

    /**
     * Extract the stamp cost from a propagation-node announce payload.
     */
    public static Double pnStampCostFromAppData(byte[] appData) {
        PnAnnounce announce = parsePnAnnounce(appData);
        return announce != null ? announce.stampCost : null;
    }

    /** Whether {@code data} is a well-formed propagation-node announce payload. */
    public static boolean pnAnnounceDataIsValid(byte[] data) {
        return parsePnAnnounce(data) != null;
    }

    /** Decoded propagation-node announce payload. */
    public static final class PnAnnounce {
        public final long    timebase;
        public final boolean propagationEnabled;
        /** Transfer and sync limits in kilobytes. */
        public final int     transferLimit, syncLimit;
        public final double  stampCost, stampCostFlexibility, peeringCost;
        public final Map<Integer, Object> metadata;

        private PnAnnounce(List<?> data) {
            timebase           = (long) number(data.get(1), "timebase");
            propagationEnabled = (Boolean) data.get(2);
            transferLimit      = (int) number(data.get(3), "propagation transfer limit");
            syncLimit          = (int) number(data.get(4), "propagation sync limit");

            // Element 5 holds the costs rounded up to integers. Nodes that support fractional
            // costs add the exact ones as element 7, which take precedence.
            double[] costs = costs(data.get(5));
            if (data.size() > 7) costs = costs(data.get(7));
            stampCost            = costs[0];
            stampCostFlexibility = costs[1];
            peeringCost          = costs[2];

            metadata = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : ((Map<?, ?>) data.get(6)).entrySet()) {
                if (e.getKey() instanceof Number) metadata.put(((Number) e.getKey()).intValue(), e.getValue());
            }
            if (!metadata.containsKey(PN_META_IMPL_NAME))
                throw new IllegalArgumentException("No implementation name in metadata");
            if (!metadata.containsKey(PN_META_VERSION))
                throw new IllegalArgumentException("No version in metadata");
        }

        private static double[] costs(Object value) {
            List<?> costs = (List<?>) value;
            return new double[]{
                number(costs.get(0), "target stamp cost"),
                number(costs.get(1), "stamp cost flexibility"),
                number(costs.get(2), "peering cost")};
        }

        private static double number(Object value, String what) {
            if (value instanceof Number) return ((Number) value).doubleValue();
            throw new IllegalArgumentException("Could not decode " + what);
        }
    }

    /**
     * Decode a propagation-node announce payload, applying the same checks as
     * {@code pn_announce_data_is_valid()} in the Python reference.
     *
     * @return the decoded payload, or null if it is invalid
     */
    public static PnAnnounce parsePnAnnounce(byte[] data) {
        if (data == null) return null;
        try (MessageUnpacker up = MessagePack.newDefaultUnpacker(data)) {
            List<?> list = (List<?>) LXMessage.unpackAnyValue(up);
            if (list.size() < 7) throw new IllegalArgumentException("Insufficient peer data");
            return new PnAnnounce(list);
        } catch (Exception e) {
            RNS.log("Could not validate propagation node announce data: " + e.getMessage(),
                    RNS.LOG_DEBUG);
            return null;
        }
    }
}
