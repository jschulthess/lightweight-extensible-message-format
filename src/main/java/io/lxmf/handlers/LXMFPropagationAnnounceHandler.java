package io.lxmf.handlers;

import io.lxmf.LXMF;
import io.lxmf.LXMRouter;
import io.lxmf.rns.RNS;
import io.lxmf.rns.RNSAnnounceHandler;
import io.lxmf.rns.RNSIdentity;

/**
 * Processes incoming LXMF propagation-node announces.
 *
 * <p>When the local node is a propagation node this handler:
 * <ul>
 *   <li>Validates the announce payload structure.</li>
 *   <li>Auto-peers with newly discovered nodes (if within depth and autopeer is enabled).</li>
 *   <li>Updates parameters for already-peered nodes.</li>
 *   <li>Unpeers nodes that advertise propagation as disabled.</li>
 * </ul>
 *
 * <p>Mirrors {@code LXMFPropagationAnnounceHandler} in the Python reference.
 */
public class LXMFPropagationAnnounceHandler implements RNSAnnounceHandler {

    private final String aspectFilter;
    private final LXMRouter lxmRouter;

    public LXMFPropagationAnnounceHandler(LXMRouter lxmRouter) {
        this.lxmRouter    = lxmRouter;
        this.aspectFilter = LXMF.APP_NAME + ".propagation";
    }

    @Override
    public String getAspectFilter() {
        return aspectFilter;
    }

    @Override
    public boolean getReceivePathResponses() {
        return true;
    }

    @Override
    public void receivedAnnounce(byte[] destinationHash, RNSIdentity announcedIdentity,
                                 byte[] appData, byte[] announcePacketHash, boolean isPathResponse) {
        try {
            if (appData == null || !lxmRouter.isPropagationNode()) return;
            LXMF.PnAnnounce announce = LXMF.parsePnAnnounce(appData);
            if (announce == null) return;

            LXMRouter.PeerParams params = new LXMRouter.PeerParams(
                    announce.timebase, announce.transferLimit, announce.syncLimit,
                    announce.stampCost, announce.stampCostFlexibility, announce.peeringCost,
                    announce.metadata);
            boolean isStaticPeer = lxmRouter.isStaticPeer(destinationHash);

            if (isStaticPeer) {
                if (!isPathResponse || lxmRouter.getPeerLastHeard(destinationHash) == 0) {
                    lxmRouter.peer(destinationHash, params);
                }
            } else {
                if (lxmRouter.isAutopeer() && !isPathResponse) {
                    if (announce.propagationEnabled) {
                        if (RNS.hopsTo(destinationHash) <= lxmRouter.getAutopeerMaxdepth()) {
                            lxmRouter.peer(destinationHash, params);
                        } else {
                            if (lxmRouter.hasPeer(destinationHash)) {
                                RNS.log("Peer " + RNS.prettyhexrep(destinationHash)
                                        + " moved outside auto-peering range, breaking peering...",
                                        RNS.LOG_NOTICE);
                                lxmRouter.unpeer(destinationHash, announce.timebase);
                            }
                        }
                    } else {
                        lxmRouter.unpeer(destinationHash, announce.timebase);
                    }
                }
            }

        } catch (Exception e) {
            RNS.log("Error while evaluating propagation node announce, ignoring announce.",
                    RNS.LOG_DEBUG);
            RNS.log("The contained exception was: " + e.getMessage(), RNS.LOG_DEBUG);
        }
    }
}
