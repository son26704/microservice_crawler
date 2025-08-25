package com.dantri.crawler;

import com.dantri.crawler.domain.Article;
import com.dantri.crawler.visited.RedisInflightGuard;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class ArticleConsumer {

    private final ArticleStorage storage;
    private final CrawlerProperties props;
    private final RedisInflightGuard inflightGuard;

    private long sixMonthsMs() { return props.getSixMonthsMillis(); }

    @KafkaListener(topics = "crawl-results", groupId = "article-indexer")
    public void consume(Article art) {
        String url = (art != null ? art.getUrl() : null);

        try {
            if (art == null) {
                log.warn("Received null Article from crawl-results");
                return;
            }
            if (art.getPublishTime() == null) {
                log.info("Skip save (no publishTime): {}", url);
                return;
            }

            long age = System.currentTimeMillis() - art.getPublishTime().getTime();
            if (age < 0) age = 0; // phòng lệch giờ hệ thống

            if (age <= sixMonthsMs()) {
                storage.save(art); // upsert vào ES index articles (id = url)
            } else {
                log.info("Skipped old article (>6 months): {}", url);
            }

        } catch (Exception e) {
            log.error("Error handling Article {}: {}", url, e.getMessage(), e);
        } finally {
            // Luôn gỡ khóa inflight cho URL này (kể cả lưu hay bỏ qua)
            if (url != null && !url.isBlank()) {
                try {
                    inflightGuard.release(url);
                } catch (Exception ex) {
                    log.warn("Failed to release inflight for {}: {}", url, ex.getMessage());
                }
            }
        }
    }
}