package com.p2p.protocol;

/** 协议错误码。 */
public final class ErrorCode {
    public static final String BAD_REQUEST = "BAD_REQUEST";
    public static final String UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION";
    public static final String NOT_REGISTERED = "NOT_REGISTERED";
    public static final String PEER_NOT_FOUND = "PEER_NOT_FOUND";
    public static final String FILE_NOT_FOUND = "FILE_NOT_FOUND";
    public static final String FILE_CONFLICT = "FILE_CONFLICT";
    public static final String SESSION_EXPIRED = "SESSION_EXPIRED";
    public static final String UNKNOWN_TYPE = "UNKNOWN_TYPE";
    public static final String INTERNAL = "INTERNAL";

    private ErrorCode() {
    }
}
