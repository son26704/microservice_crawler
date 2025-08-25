package com.dantri.crawler;

import com.dantri.crawler.domain.Article;
import com.dantri.crawler.domain.HtmlPage;
import com.dantri.crawler.OutlinkEnqueuer;
import com.dantri.crawler.CrawlerProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class HtmlContentConsumer {

    private final UniversalArticleParser parser;
    private final KafkaTemplate<String, Article> articleKafkaTemplate;
    private final OutlinkEnqueuer outlinkEnqueuer;
    private final CrawlerProperties props;

    private static final String OUT_TOPIC = "crawl-results";

    @KafkaListener(topics = "html-content", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(HtmlPage page) {
        final String url = page.getUrl();
        final int level = page.getLevel();
        final int maxLevel = props.getDefaultMaxLevel();

        try {
            // 1) Parse DOM một lần, dùng cho cả Article và Outlinks
            Document doc = Jsoup.parse(page.getHtml(), url);

            // 2) Parse Article
            Article art = parser.parseDocument(doc, url);
            if (art != null) {
                articleKafkaTemplate.send(OUT_TOPIC, art.getUrl(), art);
                log.info("Parsed and sent article: {}", art.getTitle());
            } else {
                log.warn("Parser returned null for {}", url);
            }

            // 3) Expand outlinks nếu còn trong giới hạn level
            if (level < maxLevel) {
                int nextLevel = level + 1;
                int enq = outlinkEnqueuer.enqueueOutlinks(doc, url, nextLevel);
                if (enq > 0) {
                    log.debug("Enqueued {} outlinks from {} (nextLevel={})", enq, url, nextLevel);
                }
            }
        } catch (Exception e) {
            log.error("Failed to parse or expand {}: {}", url, e.getMessage());
        }
    }
}
