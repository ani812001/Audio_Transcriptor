package com.prepxl.transcription;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class TranscriptionApplication {
    public static void main(String[] args) {
        SpringApplication.run(TranscriptionApplication.class, args);
    }
}