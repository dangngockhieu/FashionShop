package com.fashion.common.web.exception;

import lombok.Getter;
import org.springframework.http.HttpStatus;

@Getter
public enum ErrorCode {
    SUCCESS(0, "Thành công", HttpStatus.OK),

    // Common / Generic Errors (1xxx)
    INVALID_INPUT_DATA(1001, "Dữ liệu đầu vào không hợp lệ", HttpStatus.BAD_REQUEST),
    RESOURCE_NOT_FOUND(1002, "Không tìm thấy tài nguyên yêu cầu", HttpStatus.NOT_FOUND),
    UNAUTHORIZED(1003, "Bạn chưa đăng nhập hoặc phiên đăng nhập đã hết hạn", HttpStatus.UNAUTHORIZED),
    FORBIDDEN(1004, "Bạn không có quyền thực hiện hành động này", HttpStatus.FORBIDDEN),
    CONFLICT(1005, "Xung đột dữ liệu", HttpStatus.CONFLICT),
    TOO_MANY_REQUESTS(1006, "Quá nhiều yêu cầu, vui lòng thử lại sau", HttpStatus.TOO_MANY_REQUESTS),
    SERVICE_UNAVAILABLE(1007, "Dịch vụ tạm thời không khả dụng", HttpStatus.SERVICE_UNAVAILABLE),
    GATEWAY_TIMEOUT(1008, "Hết thời gian chờ phản hồi từ dịch vụ nội bộ", HttpStatus.GATEWAY_TIMEOUT),
    BAD_GATEWAY(1009, "Lỗi kết nối tới dịch vụ bên ngoài", HttpStatus.BAD_GATEWAY),
    MISSING_HEADER(1010, "Thiếu header bắt buộc", HttpStatus.BAD_REQUEST),

    // Auth & Identity Errors (2xxx)
    EMAIL_ALREADY_EXISTS(2001, "Email này đã được đăng ký trong hệ thống", HttpStatus.CONFLICT),
    INVALID_CREDENTIALS(2002, "Email hoặc mật khẩu không chính xác", HttpStatus.UNAUTHORIZED),
    ACCOUNT_LOCKED(2003, "Tài khoản của bạn đã bị khóa", HttpStatus.FORBIDDEN),
    USER_NOT_FOUND(2004, "Không tìm thấy thông tin người dùng", HttpStatus.NOT_FOUND),
    INVALID_TOKEN(2005, "Token không hợp lệ hoặc đã hết hạn", HttpStatus.UNAUTHORIZED),

    // Catalog & Inventory Errors (3xxx)
    PRODUCT_NOT_FOUND(3001, "Sản phẩm không tồn tại", HttpStatus.NOT_FOUND),
    SKU_NOT_FOUND(3002, "Biến thể sản phẩm (SKU) không tồn tại", HttpStatus.NOT_FOUND),
    CATEGORY_NOT_FOUND(3003, "Danh mục không tồn tại", HttpStatus.NOT_FOUND),
    OUT_OF_STOCK(3004, "Sản phẩm đã hết hàng", HttpStatus.CONFLICT),
    INSUFFICIENT_STOCK(3005, "Số lượng tồn kho không đủ", HttpStatus.CONFLICT),

    // Order & Saga Errors (4xxx)
    ORDER_NOT_FOUND(4001, "Không tìm thấy đơn hàng", HttpStatus.NOT_FOUND),
    ORDER_INVALID_STATE(4002, "Trạng thái đơn hàng không hợp lệ", HttpStatus.CONFLICT),
    ORDER_CANNOT_CANCEL(4003, "Không thể hủy đơn hàng ở trạng thái hiện tại", HttpStatus.CONFLICT),
    ORDER_EXPIRED(4004, "Đơn hàng đã quá hạn thanh toán", HttpStatus.GONE),

    // Payment Errors (5xxx)
    PAYMENT_NOT_FOUND(5001, "Không tìm thấy giao dịch thanh toán", HttpStatus.NOT_FOUND),
    PAYMENT_FAILED(5002, "Giao dịch thanh toán không thành công", HttpStatus.BAD_REQUEST),
    PAYMENT_CHECKSUM_INVALID(5003, "Chữ ký bảo mật thanh toán không hợp lệ", HttpStatus.BAD_REQUEST),
    PAYMENT_AMOUNT_MISMATCH(5004, "Số tiền thanh toán không khớp với đơn hàng", HttpStatus.BAD_REQUEST),
    REFUND_FAILED(5005, "Hoàn tiền không thành công", HttpStatus.BAD_GATEWAY),

    // Promotion & Voucher Errors (6xxx)
    VOUCHER_NOT_FOUND(6001, "Mã giảm giá không tồn tại", HttpStatus.NOT_FOUND),
    VOUCHER_INVALID(6002, "Mã giảm giá không hợp lệ hoặc đã hết hạn", HttpStatus.BAD_REQUEST),
    VOUCHER_EXHAUSTED(6003, "Mã giảm giá đã hết lượt sử dụng", HttpStatus.CONFLICT),
    VOUCHER_USER_LIMIT_EXCEEDED(6004, "Bạn đã dùng hết lượt cho mã giảm giá này", HttpStatus.CONFLICT),
    VOUCHER_MIN_ORDER_NOT_MET(6005, "Đơn hàng chưa đạt giá trị tối thiểu để áp dụng mã", HttpStatus.BAD_REQUEST),
    VOUCHER_TIER_NOT_ELIGIBLE(6006, "Hạng thành viên chưa đủ điều kiện áp dụng mã", HttpStatus.FORBIDDEN),

    // Loyalty & Points Errors (7xxx)
    MEMBER_ACCOUNT_NOT_FOUND(7001, "Không tìm thấy tài khoản thành viên", HttpStatus.NOT_FOUND),
    INSUFFICIENT_POINTS(7002, "Số dư điểm thưởng không đủ", HttpStatus.CONFLICT),

    // System
    INTERNAL_SERVER_ERROR(9999, "Lỗi hệ thống không xác định", HttpStatus.INTERNAL_SERVER_ERROR);

    private final int status;
    private final String message;
    private final HttpStatus httpStatus;

    ErrorCode(int status, String message, HttpStatus httpStatus) {
        this.status = status;
        this.message = message;
        this.httpStatus = httpStatus;
    }
}
