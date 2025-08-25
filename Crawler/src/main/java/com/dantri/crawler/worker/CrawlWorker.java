package com.dantri.crawler.worker;

import com.dantri.crawler.config.CrawlerProperties;
import com.dantri.crawler.visited.RedisInflightGuard;
import com.dantri.crawler.queue.CrawlQueueManager;
import com.dantri.crawler.queue.UrlTask;
import com.dantri.crawler.visited.VisitedUrlStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Scope;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Component
@Scope("prototype")
@RequiredArgsConstructor
public class CrawlWorker implements Runnable {

    @Qualifier("esVisited")
    private final VisitedUrlStore visited;                  // check đã index trong ES (articles)

    @Qualifier("kafkaQueue")
    private final CrawlQueueManager queue;                  // frontier (PriorityBlockingQueue phía KafkaQueueManager)

    private final KafkaTemplate<String, UrlTask> parserRequestKafkaTemplate; // gửi UrlTask sang "parse-requests"

    private final RedisInflightGuard inflightGuard;         // khóa phân tán inflight:<url>

    private int maxLevel;                                   // vẫn nhận từ init() (Parser sẽ xử lý outlinks/level)
    private AtomicBoolean running;
    private CrawlerProperties props;

    public CrawlWorker init(int maxLevel,
                            AtomicBoolean running,
                            CrawlerProperties props) {
        this.maxLevel = maxLevel;
        this.running = running;
        this.props = props;
        return this;
    }

    @Override
    public void run() {
        log.info("Worker {} started", Thread.currentThread().getName());

        while (running.get()) {
            UrlTask task = queue.takeTask();
            if (task == null) continue;

            final String url = normalize(task.getUrl());
            final int level = task.getLevel();

            // 1) Bỏ qua nếu đã có trong ES (đã index xong trước đó)
            if (visited.isVisited(url)) {
                log.debug("[skip-visited] {}", url);
                continue;
            }

            // 2) Giữ ghế inflight phân tán – nếu không giữ được tức là nơi khác đang xử lý
            if (!inflightGuard.tryAcquire(url)) {
                log.debug("[skip-inflight] {}", url);
                continue;
            }

            try {
                // 3) Gửi UrlTask sang Downloader qua Kafka ("parse-requests")
                parserRequestKafkaTemplate.send("parse-requests", url, new UrlTask(url, level));
                log.debug("[enqueue-parse] {} lvl={}", url, level);

                // Không expand outlinks tại Worker nữa (đã chuyển sang Parser)
                // Không gỡ inflight ở đây – Indexer sẽ gỡ khi hoàn tất xử lý URL

            } catch (Exception ex) {
                // Nếu gửi Kafka lỗi, nên gỡ khóa ngay để URL có thể được xử lý lại sớm
                inflightGuard.release(url);
                log.warn("Failed to send to parse-requests, released inflight: {} - {}", url, ex.getMessage());
            }
        }
    }

    private String normalize(String url) {
        if (url == null) return "";
        String u = url.trim();

        int hashPos = u.indexOf('#');               // bỏ fragment
        if (hashPos >= 0) u = u.substring(0, hashPos);

        // cắt dấu / cuối (giữ lại phần scheme)
        while (u.endsWith("/") && u.length() > "http://".length()) {
            u = u.substring(0, u.length() - 1);
        }
        return u;
    }
}
