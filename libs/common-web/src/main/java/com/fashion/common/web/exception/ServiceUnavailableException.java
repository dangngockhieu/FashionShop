package com.fashion.common.web.exception;

public class ServiceUnavailableException extends AppException {
    public ServiceUnavailableException(String message) {
        super(ErrorCode.SERVICE_UNAVAILABLE, message);
    }
}
