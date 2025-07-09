package com.dantri.crawler;

import com.dantri.crawler.domain.Article;
import com.dantri.crawler.visited.NonArticleUrlStore;
import com.dantri.crawler.visited.VisitedUrlStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class ArticleConsumer {
    @Qualifier("esVisited")
    private final VisitedUrlStore visited;

    @Qualifier("redisNonArticle")
    private final NonArticleUrlStore nonArticleStore;

    private final ArticleStorage storage;
    private final CrawlerProperties props;
    private long sixMonthsMs() { return props.getSixMonthsMillis(); }

    @KafkaListener(topics = "crawl-results", groupId = "article-indexer")
    public void consume(Article art) {
        String url = art.getUrl();
        if (art != null && art.getPublishTime() != null) {
            visited.markVisited(url);
            long age = System.currentTimeMillis() - art.getPublishTime().getTime();
            if (age <= sixMonthsMs()) {
                storage.save(art);
            } else {
                log.info("Skipped old article: {}", url);
            }
        } else {
            nonArticleStore.markNonArticle(url);
        }
//        log.info("Consumed and saved article: {}", article.getUrl());
    }
}
