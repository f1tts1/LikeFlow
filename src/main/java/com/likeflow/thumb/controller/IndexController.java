package com.likeflow.thumb.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.availability.ApplicationAvailability;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
public class IndexController {
    private final ApplicationAvailability availability;

    @GetMapping("/ready")
    public ResponseEntity<Void> ready() {
        return availability.getReadinessState() == ReadinessState.ACCEPTING_TRAFFIC
                ? ResponseEntity.ok().build() : ResponseEntity.status(503).build();
    }

    @GetMapping("/index")
    public String index() {
        return "hello world";
    }
}
