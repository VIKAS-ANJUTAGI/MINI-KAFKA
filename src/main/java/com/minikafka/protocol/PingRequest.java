package com.minikafka.protocol;

public record PingRequest() implements RequestBody {
    @Override
    public ApiKey apiKey() {
        return ApiKey.PING;
    }
}
