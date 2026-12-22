package com.sfkg.timeseries.common;

public class BusinessException extends RuntimeException {
    private final int code;
    private final String userMessage;

    public BusinessException(String message) {
        this(0, null, message);
    }

    public BusinessException(int code, String userMessage) {
        this(code, userMessage, userMessage);
    }

    public BusinessException(int code, String userMessage, String diagnostic) {
        super(diagnostic);
        this.code = code;
        this.userMessage = userMessage;
    }

    public int getCode() { return code; }
    public String getUserMessage() { return userMessage; }
}
