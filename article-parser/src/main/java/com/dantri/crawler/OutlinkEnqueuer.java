package com.dantri.crawler;

import com.dantri.crawler.queue.CrawlQueueManager;
import com.dantri.crawler.queue.UrlTask;
import com.dantri.crawler.visited.VisitedUrlStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jsoup.nodes.Document;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class OutlinkEnqueuer {

    @Qualifier("kafkaQueue")
    private final CrawlQueueManager queue;          // Frontier shared
    private final StringRedisTemplate redis;        // for seen:<url>
    private final CrawlerProperties props;
    private final VisitedUrlStore visited;          // ES articles check

    public int enqueueOutlinks(Document doc, String pageUrl, int nextLevel) {
        int count = 0;
        String baseHost = hostSafe(pageUrl);
        if (baseHost == null) return 0;

        for (var e : doc.select("a[href]")) {
            String hrefRaw = e.absUrl("href");
            if (hrefRaw == null || hrefRaw.isBlank()) continue;

            String href = normalize(hrefRaw);
            if (href.isBlank()) continue;

            String h = hostSafe(href);
            if (h == null || !h.equalsIgnoreCase(baseHost)) continue; // giữ nội bộ domain

            // Skip nếu đã index rồi (đã có trong ES articles)
            if (visited.isVisited(href)) continue;

            // Idempotent enqueue bằng seen:<url> (per-URL TTL)
            if (!markSeenIfFirst(href)) continue;

            try {
                queue.pushTask(new UrlTask(href, nextLevel));
                count++;
            } catch (Exception ex) {
                // Nếu push queue lỗi, nên rollback seen để có thể enqueue lại sau
                unmarkSeen(href);
                log.warn("Failed to enqueue outlink {}, rollback seen. Err={}", href, ex.getMessage());
            }
        }
        return count;
    }

    private boolean markSeenIfFirst(String url) {
        long ttlMs = props.getSeenTtlMs(); // cần cấu hình trong CrawlerProperties
        String key = props.getRedisPrefix() + ":seen:" + url;
        Boolean ok = redis.opsForValue().setIfAbsent(key, "1", ttlMs, TimeUnit.MILLISECONDS);
        return Boolean.TRUE.equals(ok);
    }

    private void unmarkSeen(String url) {
        String key = props.getRedisPrefix() + ":seen:" + url;
        try { redis.delete(key); } catch (Exception ignored) {}
    }

    private String hostSafe(String u) {
        try { return new URI(u).getHost(); } catch (Exception e) { return null; }
    }

    private String normalize(String url) {
        if (url == null) return "";
        String u = url.trim();

        int hashPos = u.indexOf('#');
        if (hashPos >= 0) u = u.substring(0, hashPos);

        while (u.endsWith("/") && u.length() > "http://".length()) {
            u = u.substring(0, u.length() - 1);
        }
        return u;
    }
}
