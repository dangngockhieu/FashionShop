package com.fashion.common.web.exception;

public class BadRequestException extends AppException {
    public BadRequestException(String message) {
        super(ErrorCode.INVALID_INPUT_DATA, message);
    }
}
