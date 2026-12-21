package com.hmdp.config;

import com.hmdp.dto.Result;
import lombok.extern.slf4j.Slf4j;
import com.hmdp.limiter.exception.RateLimitException;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@Slf4j
@RestControllerAdvice
public class WebExceptionAdvice {

    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<Result> rejected(ResponseStatusException e) {
        return ResponseEntity.status(e.getStatus()).body(Result.fail(e.getReason()));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Result> unreadable() {
        return ResponseEntity.badRequest().body(Result.fail("请求字段或格式错误"));
    }

    @ExceptionHandler(MaxUploadSizeExceededException.class)
    public ResponseEntity<Result> tooLarge() {
        return ResponseEntity.status(413).body(Result.fail("图片不能超过 2 MiB"));
    }

    @ExceptionHandler(RateLimitException.class)
    public ResponseEntity<Result> limited(RateLimitException e) {
        return ResponseEntity.status(429).header("Retry-After", Long.toString(e.getRetrySeconds())).body(Result.fail(e.getMessage()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public Result invalid(RuntimeException e) {
        return Result.fail(e.getMessage());
    }

    @ExceptionHandler(RuntimeException.class)
    public Result handleRuntimeException(RuntimeException e) {
        log.error("Request failed type={}", e.getClass().getSimpleName());
        return Result.fail("服务器异常");
    }
}
