package com.minikafka.protocol;

public record PingResponse(ErrorCode status) implements ResponseBody {
    public PingResponse {
        if (status == null) throw new IllegalArgumentException("status must not be null");
    }

    @Override
    public ApiKey apiKey() {
        return ApiKey.PING;
    }
}
