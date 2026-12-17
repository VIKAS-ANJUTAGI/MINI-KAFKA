package com.minikafka.protocol;

public interface ResponseBody {
    ApiKey apiKey();
    ErrorCode status();
}
