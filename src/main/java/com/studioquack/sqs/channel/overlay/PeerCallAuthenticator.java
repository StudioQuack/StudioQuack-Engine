package com.studioquack.sqs.channel.overlay;

/**
 * Authentication/authorization seam for the daemon→daemon peer listener ({@link OverlayPeerListener}). wires
 * {@link #allowAll()}: reachability over the WireGuard overlay is the only check (the gateway drops
 * cross-owner traffic before it arrives).
 */
public interface PeerCallAuthenticator {

    /**
     * Grant scope required by {@code POST /sqs/v1/overlay/execute}. Matches the backend's grant model.
     */
    String SCOPE_EXECUTE = "execute";
    /**
     * Grant scope required by {@code POST /sqs/v1/overlay/llm/*} (route lands in a later slice).
     */
    String SCOPE_LLM = "llm";
    /**
     * Grant scope for the overlay document-conversion routes. {@link #SCOPE_EXECUTE} is also accepted there.
     */
    String SCOPE_DOCLING = "docling";

    /**
     * Authenticates the peer and authorizes it for the route's scope.
     *
     * @param authorizationHeader the raw {@code Authorization} header value, {@code null} when absent
     * @param scope the grant scope the requested route requires ({@link #SCOPE_EXECUTE} / {@link #SCOPE_LLM})
     * @return the decision; never {@code null}
     */
    AuthResult authenticate(String authorizationHeader, String scope);

    /**
     * Accepts the caller when any of {@code scopes} is granted. A bad token is 401. 403 only when
     * every scope is denied. The default calls {@link #authenticate} once per scope.
     */
    default AuthResult authenticateAny(String authorizationHeader, String... scopes) {
        if (scopes == null || scopes.length == 0) {
            return AuthResult.deny(403, "Error_CrossEnvNotGranted", "no scope requested");
        }
        AuthResult lastDeny = null;
        for (String scope : scopes) {
            AuthResult result = authenticate(authorizationHeader, scope);
            if (result.allowed() || result.httpStatus() == 401) {
                return result;
            }
            lastDeny = result;
        }
        return lastDeny;
    }

    /**
     * Slice-1 no-op: every caller that reached the listener over the overlay is allowed. The gateway is the
     * enforcement point at this stage; the per-pair check replaces this impl in.
     */
    static PeerCallAuthenticator allowAll() {
        return (authorizationHeader, scope) -> AuthResult.allow(null);
    }

    /**
     * The decision the listener acts on. {@code httpStatus} / {@code errorCode} / {@code message} are only
     * meaningful on a denial and are written verbatim as the response, so the server never needs to know WHY a
     * call was refused.
     *
     * @param callerEnvId the authenticated caller environment id (from the mesh token {@code sub}); {@code null}
     * under the slice-1 allow-all posture
     */
    record AuthResult(boolean allowed, int httpStatus, String errorCode, String callerEnvId,
                      String message, String ownerId, String certThumbprint, String certThumbprintSha384) {

        public AuthResult(boolean allowed, int httpStatus, String errorCode, String callerEnvId,
                          String message, String ownerId, String certThumbprint) {
            this(allowed, httpStatus, errorCode, callerEnvId, message, ownerId, certThumbprint, null);
        }

        public static AuthResult allow(String callerEnvId) {
            return allow(callerEnvId, null, null, null);
        }

        public static AuthResult allow(String callerEnvId, String ownerId, String certThumbprint) {
            return allow(callerEnvId, ownerId, certThumbprint, null);
        }

        public static AuthResult allow(String callerEnvId, String ownerId,
                                       String certThumbprint, String certThumbprintSha384) {
            return new AuthResult(true, 200, null, callerEnvId, null, ownerId, certThumbprint, certThumbprintSha384);
        }

        public static AuthResult deny(int httpStatus, String errorCode, String message) {
            return new AuthResult(false, httpStatus, errorCode, null, message, null, null, null);
        }
    }
}
