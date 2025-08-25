package com.dantri.crawler.visited;

import com.dantri.crawler.config.CrawlerProperties;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
public class RedisInflightGuard {

    private final StringRedisTemplate redis;
    private final CrawlerProperties props;

    private String key(String url) {
        return props.getRedisPrefix() + ":inflight:" + url;
    }

    private long ttlMs() {
        // Lấy TTL từ config (ví dụ: settings.inflightTtlMs)
        return props.getSettings().getInflightTtlMs();
    }

    /** Cố gắng giữ ghế xử lý cho URL này (xuyên cụm). Trả về true nếu giữ được. */
    public boolean tryAcquire(String url) {
        Boolean ok = redis.opsForValue().setIfAbsent(key(url), "1", ttlMs(), TimeUnit.MILLISECONDS);
        return Boolean.TRUE.equals(ok);
    }

    /** Gỡ khóa inflight (nên gọi ở Indexer khi URL đã xử lý xong). */
    public void release(String url) {
        redis.delete(key(url));
    }
}
