package com.dantri.crawler;

import com.dantri.crawler.domain.Article;
import com.dantri.crawler.domain.HtmlPage;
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

    private static final String OUT_TOPIC = "crawl-results";

    @KafkaListener(topics = "html-content", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(HtmlPage page) {
        String url = page.getUrl();

        try {
            Document doc = Jsoup.parse(page.getHtml(), url);
            Article art = parser.parseDocument(doc, url);

            if (art != null) {
                articleKafkaTemplate.send(OUT_TOPIC, art.getUrl(), art);
                log.info("Parsed and sent article: {}", art.getTitle());
            } else {
                log.warn("Parser returned null for {}", url);
            }
        } catch (Exception e) {
            log.error("Failed to parse HTML of {}: {}", url, e.getMessage());
        }
    }
}
