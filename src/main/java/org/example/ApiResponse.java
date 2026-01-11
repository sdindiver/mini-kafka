package org.example;

/**
 * Response wrapper for API calls
 */
public class ApiResponse {
    private boolean success;
    private String message;
    private Object data;
    private int statusCode;

    public ApiResponse(boolean success, String message, Object data, int statusCode) {
        this.success = success;
        this.message = message;
        this.data = data;
        this.statusCode = statusCode;
    }

    public static ApiResponse success(Object data) {
        return new ApiResponse(true, "Success", data, 200);
    }

    public static ApiResponse success(String message, Object data) {
        return new ApiResponse(true, message, data, 200);
    }

    public static ApiResponse error(String message, int statusCode) {
        return new ApiResponse(false, message, null, statusCode);
    }

    public boolean isSuccess() {
        return success;
    }

    public String getMessage() {
        return message;
    }

    public Object getData() {
        return data;
    }

    public int getStatusCode() {
        return statusCode;
    }
}

