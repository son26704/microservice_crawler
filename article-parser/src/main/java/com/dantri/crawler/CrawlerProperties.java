package com.dantri.crawler;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "parser")
public class CrawlerProperties {
    private String redisPrefix = "crawler";
    private long requestDelayMs = 200;
    private int minBodyLength = 150;
    private int minTagLength = 20;
    private int DefaultMaxLevel = 2;
    private long SeenTtlMs = 3600000L;
}
