package com.p2p.server;

/** 携带协议错误码的业务异常，由 ws 层统一转成 ERROR 回包。 */
public class ProtocolException extends RuntimeException {

    private final String code;

    public ProtocolException(String code, String message) {
        super(message);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
