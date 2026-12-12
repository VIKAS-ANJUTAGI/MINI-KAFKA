package com.minikafka;

/** Operational failure of an append. A normal return is the committed offset. */
public final class AppendException extends LogIOException {
    public enum Outcome { REJECTED, UNKNOWN }

    private final Outcome outcome;
    private final long offset;

    AppendException(Outcome outcome, long offset, String message, Throwable cause) {
        super(message, cause);
        this.outcome = outcome;
        this.offset = offset;
    }

    public Outcome outcome() {
        return outcome;
    }

    /** Candidate offset for this request. An unknown outcome requires recovery. */
    public long offset() {
        return offset;
    }
}
