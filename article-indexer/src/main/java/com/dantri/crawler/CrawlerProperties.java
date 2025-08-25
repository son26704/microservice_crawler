package com.dantri.crawler;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "indexer")
public class CrawlerProperties {
    private String redisPrefix = "crawler";
    private long nonArticleTtl = 18000000L;
    private long sixMonthsMillis = 15552000000L;
    private long inflightTtlMs = 3600000L;
}
