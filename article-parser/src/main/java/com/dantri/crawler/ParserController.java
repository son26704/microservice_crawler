package com.dantri.crawler;

import com.dantri.crawler.domain.Article;
import com.dantri.crawler.UniversalArticleParser;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/parse")
@RequiredArgsConstructor
public class ParserController {
    private final UniversalArticleParser parser;

    @PostMapping
    public ResponseEntity<Article> parse(@RequestBody Map<String, String> req) {
        String url = req.get("url");
        if (url == null || url.isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        Article art = parser.parseUrl(url);
        if (art == null) return ResponseEntity.notFound().build();
        return ResponseEntity.ok(art);
    }
}