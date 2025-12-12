package com.prepxl.transcription.controller;

import com.prepxl.transcription.model.AudioChunk;
import com.prepxl.transcription.model.TranscriptionResponse;
import com.prepxl.transcription.service.GeminiTranscriptionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@Slf4j
@RestController
@RequestMapping("/api/transcription")
@RequiredArgsConstructor
public class TranscriptionController {

    private final GeminiTranscriptionService transcriptionService;
    private final Sinks.Many<AudioChunk> audioSink = Sinks.many().multicast().onBackpressureBuffer();

    @PostMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<TranscriptionResponse> streamTranscription(@RequestBody Flux<AudioChunk> audioChunks) {
        log.info("Starting transcription stream");
        return transcriptionService.streamTranscription(audioChunks);
    }

    @PostMapping("/chunk")
    public Mono<String> receiveChunk(@RequestBody AudioChunk chunk) {
        log.debug("Received audio chunk at timestamp: {}", chunk.getTimestamp());
        audioSink.tryEmitNext(chunk);
        return Mono.just("Chunk received");
    }

    @GetMapping(value = "/subscribe", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<TranscriptionResponse> subscribeToTranscriptions() {
        log.info("Client subscribed to transcriptions");
        return transcriptionService.streamTranscription(audioSink.asFlux());
    }
}