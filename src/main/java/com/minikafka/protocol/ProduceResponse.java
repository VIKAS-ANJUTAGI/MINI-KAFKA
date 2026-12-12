package com.minikafka.protocol;

public record ProduceResponse(ErrorCode status, long baseOffset) implements ResponseBody {
    public ProduceResponse {
        if (status == null) throw new IllegalArgumentException("status must not be null");
        if (baseOffset < 0) throw new IllegalArgumentException("baseOffset must be nonnegative");
    }

    @Override
    public ApiKey apiKey() {
        return ApiKey.PRODUCE;
    }
}
