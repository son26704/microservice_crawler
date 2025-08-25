package com.dantri.crawler;

import com.dantri.crawler.domain.HtmlPage;
import com.dantri.crawler.domain.UrlTask;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class HtmlContentDownloader {

    private final KafkaTemplate<String, HtmlPage> kafkaTemplate;

    private final OkHttpClient client = new OkHttpClient.Builder()
            .connectTimeout(10, TimeUnit.SECONDS)
            .readTimeout(10, TimeUnit.SECONDS)
            .writeTimeout(10, TimeUnit.SECONDS)
            .build();

    private static final String OUT_TOPIC = "html-content";

    @KafkaListener(topics = "parse-requests", groupId = "downloader")
    public void handleUrlTask(UrlTask task) {
        String url = task.getUrl();
        int level = task.getLevel();

        Request request = new Request.Builder()
                .url(url)
                .header("User-Agent", "Mozilla/5.0")
                .header("Referer", "https://www.google.com")
                .build();

        try (Response response = client.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                log.warn("Failed to fetch URL: {} - HTTP {}", url, response.code());
                return;
            }

            String html = response.body().string();
            HtmlPage page = new HtmlPage(url, html, level);

            kafkaTemplate.send(OUT_TOPIC, url, page);
            log.info("Downloaded and sent HTML of {} (level={})", url, level);

        } catch (IOException e) {
            log.error("Error downloading {}: {}", url, e.getMessage());
        }
    }
}
