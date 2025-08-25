package com.dantri.crawler.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class HtmlPage {
    private String url;
    private String html;
    private int level;
}