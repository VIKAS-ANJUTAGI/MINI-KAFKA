package com.minikafka;

public class LogIOException extends RuntimeException {
    public LogIOException(String message, Throwable cause) {
        super(message, cause);
    }
}
