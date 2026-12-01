package com.fashion.common.web.exception;

public class ConflictException extends AppException {
    public ConflictException(String message) {
        super(ErrorCode.CONFLICT, message);
    }
}
