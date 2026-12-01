package com.fashion.common.web.exception;

import com.fashion.common.web.dto.ApiResponse;
import com.fashion.common.web.filter.CorrelationIdFilter;
import jakarta.validation.ConstraintViolationException;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.LinkedHashMap;
import java.util.Map;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(AppException.class)
    public ResponseEntity<ApiResponse<Void>> handleAppException(AppException exception) {
        ErrorCode errorCode = exception.getErrorCode();
        if (errorCode.getHttpStatus().is5xxServerError()) {
            log.error("Application error [{}]: {}", errorCode.getStatus(), exception.getMessage());
        } else {
            log.warn("Application error [{}]: {}", errorCode.getStatus(), exception.getMessage());
        }
        return buildErrorResponse(errorCode.getHttpStatus(), errorCode.getStatus(), exception.getMessage(), null);
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiResponse<Void>> handleValidationException(MethodArgumentNotValidException exception) {
        Map<String, String> errors = new LinkedHashMap<>();
        for (FieldError fieldError : exception.getBindingResult().getFieldErrors()) {
            errors.put(fieldError.getField(), fieldError.getDefaultMessage());
        }
        ErrorCode code = ErrorCode.INVALID_INPUT_DATA;
        return buildErrorResponse(code.getHttpStatus(), code.getStatus(), code.getMessage(), errors);
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<ApiResponse<Void>> handleConstraintViolation(ConstraintViolationException exception) {
        Map<String, String> errors = new LinkedHashMap<>();
        exception.getConstraintViolations().forEach(violation ->
                errors.put(violation.getPropertyPath().toString(), violation.getMessage())
        );
        ErrorCode code = ErrorCode.INVALID_INPUT_DATA;
        return buildErrorResponse(code.getHttpStatus(), code.getStatus(), code.getMessage(), errors);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiResponse<Void>> handleMessageNotReadable(HttpMessageNotReadableException exception) {
        ErrorCode code = ErrorCode.INVALID_INPUT_DATA;
        return buildErrorResponse(code.getHttpStatus(), code.getStatus(), "Request body không đúng định dạng JSON", null);
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    public ResponseEntity<ApiResponse<Void>> handleMissingHeader(MissingRequestHeaderException exception) {
        ErrorCode code = ErrorCode.MISSING_HEADER;
        return buildErrorResponse(code.getHttpStatus(), code.getStatus(),
                "Thiếu header bắt buộc: " + exception.getHeaderName(), null);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiResponse<Void>> handleUnexpectedException(Exception exception) {
        log.error("Unexpected error occurred", exception);
        ErrorCode code = ErrorCode.INTERNAL_SERVER_ERROR;
        return buildErrorResponse(code.getHttpStatus(), code.getStatus(), code.getMessage(), null);
    }

    private ResponseEntity<ApiResponse<Void>> buildErrorResponse(
            HttpStatus httpStatus,
            int statusCode,
            String message,
            Map<String, String> errors) {
        String correlationId = MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY);
        return ResponseEntity.status(httpStatus)
                .body(ApiResponse.error(statusCode, message, errors, correlationId));
    }
}
