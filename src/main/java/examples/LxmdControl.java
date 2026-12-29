package examples;

// Reticulum License
//
// Copyright (c) 2020-2025 Mark Qvist
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// - The Software shall not be used in any kind of system which includes amongst
//   its functions the ability to purposefully do harm to human beings.
//
// - The Software shall not be used, directly or indirectly, in the creation of
//   an artificial intelligence, machine learning or language model training
//   dataset, including but not limited to any use that contributes to the
//   training or development of such a model or algorithm.
//
// - The above copyright notice and this permission notice shall be included in
//   all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

import io.lxmf.LXMF;
import io.lxmf.LXMPeer;
import io.lxmf.LXMRouter;
import io.lxmf.rns.RNS;
import io.lxmf.rns.RNSDestination;
import io.lxmf.rns.RNSIdentity;
import io.lxmf.rns.RNSLink;

import java.text.Normalizer;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;

/** Queries and controls a running propagation node, for the remote commands of {@link LxmdDaemon}. */
final class LxmdControl {

    // Exit codes of the Python lxmd
    static final int EXIT_TIMEOUT      = 200;
    static final int EXIT_NO_CONFIG    = 201;
    static final int EXIT_NO_IDENTITY  = 202;
    static final int EXIT_INVALID      = 203;
    static final int EXIT_NO_ACCESS    = 204;
    static final int EXIT_INVALID_DATA = 205;
    static final int EXIT_NOT_FOUND    = 206;
    static final int EXIT_NO_RESPONSE  = 207;

    private static final double RESOLVE_TIMEOUT_S = 5;
    private static final long   PATH_RETRY_NS     = 1_500_000_000L;
    private static final int    MAX_NAME_LENGTH   = 45;
    private static final int    HOPS_UNKNOWN      = 128;

    /** Ends a command with a message and an exit code. */
    static final class Failure extends Exception {
        final int exitCode;

        Failure(int exitCode, String message) {
            super(message);
            this.exitCode = exitCode;
        }
    }

    private LxmdControl() {}

    /** The identity of the node with this destination hash, or {@code own} if none was given. */
    static RNSIdentity resolveNode(byte[] remote, RNSIdentity own) throws Failure {
        if (remote == null) return own;
        RNSIdentity identity = RNS.recallIdentity(remote);
        if (identity == null) {
            awaitPath(remote, () -> RNS.recallIdentity(remote) != null, deadline(RESOLVE_TIMEOUT_S), "Resolving remote identity");
            identity = RNS.recallIdentity(remote);
        }
        return identity;
    }

    /** Send a request to the control destination of a node and return its answer. */
    static Object request(RNSIdentity own, RNSIdentity node, String path, byte[] data,
                          double timeout, String action) throws Failure {
        RNSDestination control = RNS.createDestination(node, RNSDestination.OUT, RNSDestination.SINGLE,
                LXMF.APP_NAME, "propagation", "control");
        awaitPath(control.getHash(), () -> RNS.hasPath(control.getHash()), deadline(timeout), action);

        // Computing the stamp of the link request can take seconds, so the time for the answer starts after it
        RNSLink link  = RNS.createLink(control, null, null);
        long deadline = deadline(timeout);
        try {
            await(() -> link.getStatus() == RNSLink.ACTIVE, deadline, action);
            link.identify(own);
            CompletableFuture<Object> response = new CompletableFuture<>();
            // A failed request has no answer either, so it ends in the timeout as in the Python lxmd
            link.request(path, data, receipt -> response.complete(receipt.getResponse()), null);
            await(response::isDone, deadline, action);
            return checked(response.join());
        } finally {
            link.teardown();
        }
    }

    /** Return the answer of a node, unless it is an error. */
    static Object checked(Object response) throws Failure {
        if (response == null) throw new Failure(EXIT_NO_RESPONSE, "Empty response received");
        if (response instanceof Number) {
            switch (((Number) response).intValue()) {
                case LXMPeer.ERROR_NO_IDENTITY:  throw new Failure(EXIT_INVALID, "Remote received no identity");
                case LXMPeer.ERROR_NO_ACCESS:    throw new Failure(EXIT_NO_ACCESS, "Access denied");
                case LXMPeer.ERROR_INVALID_DATA: throw new Failure(EXIT_INVALID_DATA, "Invalid data received by remote");
                case LXMPeer.ERROR_NOT_FOUND:    throw new Failure(EXIT_NOT_FOUND, "The requested peer was not found");
                default:                         throw new Failure(EXIT_INVALID_DATA, "Unexpected response: " + response);
            }
        }
        return response;
    }

    static byte[] parseHash(String hex, String what) throws Failure {
        int length = RNS.TRUNCATED_HASHLENGTH / 8 * 2;
        if (!hex.matches("[0-9a-fA-F]{" + length + "}"))
            throw new Failure(EXIT_INVALID, "Invalid " + what + " destination hash: must be " + length + " hexadecimal characters");
        return LxmdDaemon.hexToBytes(hex);
    }

    private static long deadline(double seconds) {
        return System.nanoTime() + (long) (seconds * 1e9);
    }

    /** Request a path until the condition holds. Requests get lost while the interfaces are still connecting. */
    private static void awaitPath(byte[] destination, BooleanSupplier condition, long deadline, String action) throws Failure {
        long[] nextRequest = {System.nanoTime()};
        await(() -> {
            if (condition.getAsBoolean()) return true;
            if (System.nanoTime() - nextRequest[0] >= 0) {
                RNS.requestPath(destination);
                nextRequest[0] = System.nanoTime() + PATH_RETRY_NS;
            }
            return false;
        }, deadline, action);
    }

    private static void await(BooleanSupplier condition, long deadline, String action) throws Failure {
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline > 0) throw new Failure(EXIT_TIMEOUT, action + " timed out, exiting now");
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new Failure(EXIT_TIMEOUT, action + " was interrupted");
            }
        }
    }

    // ── Status report ─────────────────────────────────────────────────────────

    /** Format the answer to {@link LXMRouter#STATS_GET_PATH} like the Python lxmd. */
    static String formatStatus(Map<?, ?> s, boolean showStatus, boolean showPeers, double now) {
        Map<?, ?> store   = map(s, "messagestore");
        Map<?, ?> clients = map(s, "clients");
        Map<?, ?> peers   = map(s, "peers");

        int available = 0;
        long incoming = 0, outgoing = 0, rxBytes = 0, txBytes = 0;
        for (Object value : peers.values()) {
            Map<?, ?> p = (Map<?, ?>) value;
            Map<?, ?> messages = map(p, "messages");
            incoming += integer(messages, "incoming");
            outgoing += integer(messages, "outgoing");
            rxBytes  += integer(p, "rx_bytes");
            txBytes  += integer(p, "tx_bytes");
            if (Boolean.TRUE.equals(p.get("alive"))) available++;
        }
        long unpeered      = integer(s, "unpeered_propagation_incoming");
        long unpeeredBytes = integer(s, "unpeered_propagation_rx_bytes");
        long fromClients   = integer(clients, "client_propagation_messages_received");
        long total         = incoming + unpeered + fromClients;

        StringBuilder out = new StringBuilder();
        line(out, "");
        line(out, "LXMF Propagation Node running on %s, uptime is %s",
                RNS.prettyhexrep((byte[]) s.get("destination_hash")), RNS.prettytime(number(s, "uptime")));

        if (showStatus) {
            long bytes = integer(store, "bytes");
            long limit = integer(store, "limit");
            line(out, limit > 0 ? "Messagestore contains %d messages, %s (%s%% utilised of %s)"
                                : "Messagestore contains %d messages, %s (no limit)",
                    integer(store, "count"), RNS.prettysize(bytes),
                    limit > 0 ? decimal(100.0 * bytes / limit) : "", RNS.prettysize(limit));
            line(out, "Required propagation stamp cost is %s, flexibility is %s",
                    text(s, "target_stamp_cost"), text(s, "stamp_cost_flexibility"));
            line(out, "Peering cost is %s, max remote peering cost is %s", text(s, "peering_cost"), text(s, "max_peering_cost"));
            line(out, "Accepting propagated messages from %s",
                    Boolean.TRUE.equals(s.get("from_static_only")) ? "static peers only" : "all nodes");
            line(out, "%s message limit, %s sync limit", kilobytes(s, "propagation_limit"), kilobytes(s, "sync_limit"));
            line(out, "");
            line(out, "Peers   : %s total (peer limit is %s)", text(s, "total_peers"), text(s, "max_peers"));
            line(out, "          %s discovered, %s static", text(s, "discovered_peers"), text(s, "static_peers"));
            line(out, "          %d available, %d unreachable", available, peers.size() - available);
            line(out, "");
            line(out, "Traffic : %d messages received in total (%s)", total, RNS.prettysize(rxBytes + unpeeredBytes));
            line(out, "          %d messages received from peered nodes (%s)", incoming, RNS.prettysize(rxBytes));
            line(out, "          %d messages received from unpeered nodes (%s)", unpeered, RNS.prettysize(unpeeredBytes));
            line(out, "          %d messages transferred to peered nodes (%s)", outgoing, RNS.prettysize(txBytes));
            line(out, "          %d propagation messages received directly from clients", fromClients);
            line(out, "          %d propagation messages served to clients",
                    integer(clients, "client_propagation_messages_served"));
            line(out, "          Distribution factor is %s", decimal(total != 0 ? (double) outgoing / total : 0));
            line(out, "");
        }

        if (showPeers) {
            if (!showStatus) line(out, "");
            for (Map.Entry<?, ?> e : peers.entrySet()) formatPeer(out, (byte[]) e.getKey(), (Map<?, ?>) e.getValue(), now);
        }
        return out.toString();
    }

    private static void formatPeer(StringBuilder out, byte[] hash, Map<?, ?> p, double now) {
        Map<?, ?> messages = map(p, "messages");
        String type = "static".equals(p.get("type")) ? "Static peer     "
                    : "discovered".equals(p.get("type")) ? "Discovered peer " : "Unknown peer    ";
        long hops = integer(p, "network_distance");
        String distance = hops >= HOPS_UNKNOWN ? "hops unknown" : hops + (hops == 1 ? " hop away" : " hops away");
        double lastSync = number(p, "last_sync_attempt");
        String synced = lastSync != 0 ? "last synced " + RNS.prettytime(Math.max(now - lastSync, 0)) + " ago" : "never synced";
        String implementation = sanitize(p.get("remote_impl"));
        String version        = sanitize(p.get("remote_vers"));
        String name           = sanitize(p.get("name"));
        long unhandled        = integer(messages, "unhandled");

        line(out, "  %s%s", type, RNS.prettyhexrep(hash));
        if (!name.isEmpty()) line(out, "    Name       : %s",
                name.length() > MAX_NAME_LENGTH ? name.substring(0, MAX_NAME_LENGTH) + "..." : name);
        line(out, "    Status     : %s, %s, last heard %s ago", Boolean.TRUE.equals(p.get("alive")) ? "Available" : "Unreachable",
                distance, RNS.prettytime(Math.max(now - number(p, "last_heard"), 0)));
        line(out, "    Running    : %s%s", implementation.isEmpty() ? "Unknown implementation" : implementation,
                version.isEmpty() ? ", unknown version" : " " + version);
        line(out, "    Costs      : Propagation %s (flex %s), peering %s",
                text(p, "target_stamp_cost"), text(p, "stamp_cost_flexibility"), text(p, "peering_cost"));
        line(out, "    Sync key   : %s", p.get("peering_key") == null ? "Not generated" : "Generated, value is " + p.get("peering_key"));
        line(out, "    Speeds     : %s STR, %s LER", RNS.prettyspeed(number(p, "str")), RNS.prettyspeed(number(p, "ler")));
        line(out, "    Limits     : %s message limit, %s sync limit", kilobytes(p, "transfer_limit"), kilobytes(p, "sync_limit"));
        line(out, "    Messages   : %d offered, %d outgoing, %d incoming, %s%% acceptance rate", integer(messages, "offered"),
                integer(messages, "outgoing"), integer(messages, "incoming"), decimal(number(p, "acceptance_rate") * 100));
        line(out, "    Traffic    : %s received, %s sent",
                RNS.prettysize(integer(p, "rx_bytes")), RNS.prettysize(integer(p, "tx_bytes")));
        line(out, "    Sync state : %d unhandled message%s, %s", unhandled, unhandled == 1 ? "" : "s", synced);
        line(out, "");
    }

    /** Reduce text from another node to letters, digits, punctuation and spaces, so it can't control the terminal. */
    static String sanitize(Object value) {
        if (value == null) return "";
        return Normalizer.normalize(value.toString(), Normalizer.Form.NFKC)
                .replaceAll("[\\p{Z}]+", " ")
                .replaceAll("[^\\p{L}\\p{N}\\p{P}\\p{Mc} ]", "")
                .replaceAll(" +", " ").trim();
    }

    private static void line(StringBuilder out, String format, Object... args) {
        out.append(String.format(Locale.ROOT, format, args)).append(System.lineSeparator());
    }

    private static Map<?, ?> map(Map<?, ?> m, String key) {
        Object v = m.get(key);
        return v instanceof Map ? (Map<?, ?>) v : Map.of();
    }

    private static double number(Map<?, ?> m, String key) {
        Object v = m.get(key);
        return v instanceof Number ? ((Number) v).doubleValue() : 0;
    }

    private static long integer(Map<?, ?> m, String key) {
        return (long) number(m, key);
    }

    private static String text(Map<?, ?> m, String key) {
        Object v = m.get(key);
        return v == null ? "unknown" : v instanceof Double ? decimal((Double) v) : v.toString();
    }

    private static String decimal(double value) {
        return String.valueOf(Math.round(value * 100) / 100.0);
    }

    private static String kilobytes(Map<?, ?> m, String key) {
        double v = number(m, key);
        return v > 0 ? RNS.prettysize((long) (v * 1000)) : "unknown";
    }
}
