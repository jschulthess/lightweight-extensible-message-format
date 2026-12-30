package io.lxmf;

import io.lxmf.rns.RNS;
import org.msgpack.core.MessageBufferPacker;
import org.msgpack.core.MessagePack;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Proof-of-work stamp generation and validation for LXMF messages.
 *
 * <p>A "stamp" is a 32-byte value such that
 * {@code SHA-256(workblock || stamp)} does not exceed the target given by {@code stamp_cost}.
 * The workblock is the message ID itself. Before LXMF 1.3.2 it was expanded from the message ID
 * via iterated HKDF; stamps in that legacy format are still accepted, as in the reference.
 *
 * <p>Costs and values are fractional, see {@link StampCost}.
 *
 * <p>This class faithfully translates {@code LXStamper.py} from the Python reference
 * implementation, replacing Python's multiprocessing module with Java's thread pool.
 */
public final class LXStamper {

    /** Expansion rounds for generated stamps. Zero means the workblock is not expanded. */
    public static final int WORKBLOCK_EXPAND_ROUNDS         = 0;
    public static final int WORKBLOCK_EXPAND_ROUNDS_PN      = 0;
    public static final int WORKBLOCK_EXPAND_ROUNDS_PEERING = 0;
    /** Expansion rounds used before LXMF 1.3.2, only for validating stamps from older nodes. */
    public static final int WORKBLOCK_EXPAND_ROUNDS_LEGACY         = 3000;
    public static final int WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY      = 1000;
    public static final int WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY = 25;
    /** Size of a stamp in bytes (SHA-256 output = 32 bytes). */
    public static final int STAMP_SIZE                      = RNS.HASHLENGTH / 8;
    /** Minimum transient-list size before multiprocessing is used for PN validation. */
    public static final int PN_VALIDATION_POOL_MIN_SIZE     = 256;

    /** Each active stamp-generation job; keyed by message ID bytes. */
    private static final Map<BytesKey, AtomicBoolean> activeJobs = new ConcurrentHashMap<>();

    private LXStamper() {}

    // ── Workblock ─────────────────────────────────────────────────────────────

    /**
     * Expand {@code material} into a large pseudo-random workblock via iterated HKDF.
     * Each round produces 256 bytes; the total workblock is {@code expandRounds * 256} bytes.
     * With zero rounds the workblock is {@code material} itself.
     *
     * <p>Wire-compatible with Python:
     * <pre>
     *   for n in range(expand_rounds):
     *       workblock += HKDF(length=256, IKM=material,
     *                         salt=SHA256(material + msgpack.packb(n)), info=None)
     * </pre>
     */
    public static byte[] stampWorkblock(byte[] material, int expandRounds) {
        if (expandRounds == 0) return material;
        byte[] workblock = new byte[expandRounds * 256];
        for (int n = 0; n < expandRounds; n++) {
            byte[] salt = RNS.fullHash(RNS.concat(material, msgpackInt(n)));
            byte[] block = RNS.hkdf(256, material, salt, null);
            System.arraycopy(block, 0, workblock, n * 256, 256);
        }
        return workblock;
    }

    /** Value of {@code stamp}: the highest cost it satisfies. */
    public static double stampValue(byte[] workblock, byte[] stamp) {
        return StampCost.valueOf(RNS.fullHash(RNS.concat(workblock, stamp)));
    }

    /** Whether {@code stamp} satisfies {@code targetCost}. */
    public static boolean stampValid(byte[] stamp, double targetCost, byte[] workblock) {
        return meetsTarget(stamp, StampCost.target(targetCost), workblock);
    }

    private static boolean meetsTarget(byte[] stamp, BigInteger target, byte[] workblock) {
        return new BigInteger(1, RNS.fullHash(RNS.concat(workblock, stamp))).compareTo(target) <= 0;
    }

    /**
     * Validate a stamp in the current format, falling back to the legacy expanded format.
     *
     * @return the stamp value, or null if the stamp is invalid in both formats
     */
    static Double validatedValue(byte[] material, byte[] stamp, double targetCost, int legacyRounds) {
        if (stampValid(stamp, targetCost, material)) return stampValue(material, stamp);
        byte[] legacy = stampWorkblock(material, legacyRounds);
        return stampValid(stamp, targetCost, legacy) ? stampValue(legacy, stamp) : null;
    }

    // ── Peering key validation ─────────────────────────────────────────────────

    public static boolean validatePeeringKey(byte[] peeringId, byte[] peeringKey, double targetCost) {
        return validatedValue(peeringId, peeringKey, targetCost,
                WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY) != null;
    }

    // ── Propagation-node stamp validation ─────────────────────────────────────

    /** Result of validating a single propagation-node stamp. */
    public static final class ValidatedPnStamp {
        public final byte[] transientId;
        public final byte[] lxmData;
        public final double value;
        public final byte[] stamp;

        ValidatedPnStamp(byte[] transientId, byte[] lxmData, double value, byte[] stamp) {
            this.transientId = transientId;
            this.lxmData     = lxmData;
            this.value       = value;
            this.stamp       = stamp;
        }
    }

    /**
     * Validate a single propagation-node stamp from raw transient data.
     * The last {@link #STAMP_SIZE} bytes are treated as the stamp; the rest as lxm_data.
     * Returns null if invalid.
     */
    public static ValidatedPnStamp validatePnStamp(byte[] transientData, double targetCost) {
        int lxmfOverhead = LXMessage.LXMF_OVERHEAD;
        if (transientData.length <= lxmfOverhead + STAMP_SIZE) return null;

        byte[] lxmData    = Arrays.copyOf(transientData, transientData.length - STAMP_SIZE);
        byte[] stamp       = Arrays.copyOfRange(transientData, transientData.length - STAMP_SIZE, transientData.length);
        byte[] transientId = RNS.fullHash(lxmData);

        Double value = validatedValue(transientId, stamp, targetCost, WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY);
        if (value == null) return null;
        return new ValidatedPnStamp(transientId, lxmData, value, stamp);
    }

    /**
     * Batch-validate a list of raw transient payloads.
     * Uses a thread pool when the list is large enough.
     */
    public static List<ValidatedPnStamp> validatePnStamps(List<byte[]> transientList, double targetCost) {
        if (transientList.size() <= PN_VALIDATION_POOL_MIN_SIZE) {
            return validatePnStampsSimple(transientList, targetCost);
        }
        return validatePnStampsThreaded(transientList, targetCost);
    }

    private static List<ValidatedPnStamp> validatePnStampsSimple(List<byte[]> list, double targetCost) {
        List<ValidatedPnStamp> results = new ArrayList<>();
        for (byte[] data : list) {
            ValidatedPnStamp v = validatePnStamp(data, targetCost);
            if (v != null) results.add(v);
        }
        return results;
    }

    private static List<ValidatedPnStamp> validatePnStampsThreaded(List<byte[]> list, double targetCost) {
        int cores   = Runtime.getRuntime().availableProcessors();
        int threads = Math.min(cores, (int) Math.ceil((double) list.size() / PN_VALIDATION_POOL_MIN_SIZE));
        RNS.log("Validating " + list.size() + " stamps using " + threads + " threads...", RNS.LOG_VERBOSE);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<ValidatedPnStamp>> futures = new ArrayList<>(list.size());

        for (byte[] data : list) {
            futures.add(pool.submit(() -> validatePnStamp(data, targetCost)));
        }
        pool.shutdown();

        List<ValidatedPnStamp> results = new ArrayList<>();
        for (Future<ValidatedPnStamp> f : futures) {
            try {
                ValidatedPnStamp v = f.get();
                if (v != null) results.add(v);
            } catch (Exception ignored) {}
        }
        RNS.log("Validation pool completed for " + list.size() + " stamps", RNS.LOG_VERBOSE);
        return results;
    }

    // ── Stamp generation ──────────────────────────────────────────────────────

    /** Result of stamp generation: the 32-byte stamp and its numeric value. */
    public static final class GeneratedStamp {
        public final byte[] stamp;
        public final double value;

        GeneratedStamp(byte[] stamp, double value) {
            this.stamp = stamp;
            this.value = value;
        }
    }

    /**
     * Brute-force search for a valid stamp.
     *
     * <p>Uses all available CPU cores (via a thread pool) to find a 32-byte random value
     * that satisfies the cost requirement.  Can be cancelled with {@link #cancelWork(byte[])}.
     *
     * @param messageId     the message ID (or transient ID for PN stamps)
     * @param stampCost     required stamp cost, between 0 and {@link StampCost#CAP}
     * @param expandRounds  workblock expansion rounds
     * @return the found stamp and its value, or null if cancelled
     */
    public static GeneratedStamp generateStamp(byte[] messageId, double stampCost, int expandRounds) {
        if (!(stampCost >= 0 && stampCost <= StampCost.CAP))
            throw new IllegalArgumentException("Invalid stamp cost " + stampCost + ", cannot generate");

        RNS.log("Generating stamp with cost " + stampCost + " for " + RNS.prettyhexrep(messageId) + "...",
                RNS.LOG_DEBUG);

        byte[] workblock  = stampWorkblock(messageId, expandRounds);
        AtomicBoolean cancelled = new AtomicBoolean(false);
        BytesKey key = new BytesKey(messageId);
        activeJobs.put(key, cancelled);

        long startTime = System.currentTimeMillis();
        GeneratedStamp result = findStamp(stampCost, workblock, cancelled);
        activeJobs.remove(key);

        double duration = (System.currentTimeMillis() - startTime) / 1000.0;
        if (result != null) {
            RNS.log("Stamp with value " + result.value + " generated in "
                    + RNS.prettytime(duration), RNS.LOG_DEBUG);
        }
        return result;
    }

    /** Overload using default expansion rounds for normal delivery stamps. */
    public static GeneratedStamp generateStamp(byte[] messageId, double stampCost) {
        return generateStamp(messageId, stampCost, WORKBLOCK_EXPAND_ROUNDS);
    }

    /** Signal the stamp-generation job for {@code messageId} to stop. */
    public static void cancelWork(byte[] messageId) {
        AtomicBoolean cancelled = activeJobs.get(new BytesKey(messageId));
        if (cancelled != null) cancelled.set(true);
    }

    private static GeneratedStamp findStamp(double stampCost, byte[] workblock, AtomicBoolean cancelled) {
        BigInteger target = StampCost.target(stampCost);
        int cores = Runtime.getRuntime().availableProcessors();
        AtomicReference<byte[]> found   = new AtomicReference<>(null);
        AtomicLong totalRounds          = new AtomicLong(0);
        AtomicBoolean workerDone        = new AtomicBoolean(false);

        ExecutorService pool = Executors.newFixedThreadPool(cores);
        List<Future<?>> futures = new ArrayList<>(cores);

        for (int w = 0; w < cores; w++) {
            futures.add(pool.submit(() -> {
                while (!cancelled.get() && !workerDone.get()) {
                    byte[] pstamp = RNS.randomBytes(STAMP_SIZE);
                    totalRounds.incrementAndGet();
                    if (meetsTarget(pstamp, target, workblock)) {
                        if (found.compareAndSet(null, pstamp)) {
                            workerDone.set(true);
                        }
                        return;
                    }
                }
            }));
        }

        // Wait for a result or cancellation
        for (Future<?> f : futures) {
            try { f.get(); } catch (Exception ignored) {}
        }
        pool.shutdownNow();

        byte[] stamp = found.get();
        if (stamp == null) return null;
        double value = stampValue(workblock, stamp);
        return new GeneratedStamp(stamp, value);
    }

    // ── Internal helpers ──────────────────────────────────────────────────────

    /**
     * Encode an integer as a msgpack byte sequence, wire-compatible with Python's
     * {@code msgpack.packb(n)}.
     */
    static byte[] msgpackInt(int n) {
        try {
            MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
            packer.packInt(n);
            return packer.toByteArray();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Wrapper to use byte arrays as map keys with value-based equality.
     */
    private static final class BytesKey {
        private final byte[] data;

        BytesKey(byte[] data) { this.data = data; }

        @Override public boolean equals(Object o) {
            return o instanceof BytesKey && Arrays.equals(data, ((BytesKey) o).data);
        }

        @Override public int hashCode() { return Arrays.hashCode(data); }
    }
}