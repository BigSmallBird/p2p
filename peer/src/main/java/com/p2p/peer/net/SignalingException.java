package com.p2p.peer.net;

/** 信令相关的异常，携带协议错误码。 */
public class SignalingException extends RuntimeException {

    private final String code;

    public SignalingException(String code, String message) {
        super(message);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
