package com.kdn.pmispoller;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class PmisPollerApplication {
    public static void main(String[] args) {
        SpringApplication.run(PmisPollerApplication.class, args);
    }
}
