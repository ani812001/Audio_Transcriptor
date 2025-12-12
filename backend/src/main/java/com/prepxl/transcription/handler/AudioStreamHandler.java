package com.prepxl.transcription.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.prepxl.transcription.model.AudioChunk;
import com.prepxl.transcription.model.TranscriptionResponse;
import com.prepxl.transcription.service.GeminiTranscriptionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

@Slf4j
@Component
@RequiredArgsConstructor
public class AudioStreamHandler implements WebSocketHandler {

    private final GeminiTranscriptionService transcriptionService;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        log.info("WebSocket connection established: {}", session.getId());

        Sinks.Many<AudioChunk> audioSink = Sinks.many().multicast().onBackpressureBuffer();

        // Receive audio chunks from client
        Mono<Void> input = session.receive()
                .map(msg -> msg.getPayloadAsText())
                .doOnNext(payload -> {
                    try {
                        AudioChunk chunk = objectMapper.readValue(payload, AudioChunk.class);
                        audioSink.tryEmitNext(chunk);
                    } catch (Exception e) {
                        log.error("Error parsing audio chunk", e);
                    }
                })
                .doOnError(error -> log.error("Error receiving audio", error))
                .doOnComplete(() -> {
                    log.info("Audio input stream completed");
                    audioSink.tryEmitComplete();
                })
                .then();

        // Stream transcriptions back to client
        Flux<TranscriptionResponse> transcriptions = transcriptionService
                .streamTranscription(audioSink.asFlux());

        Mono<Void> output = session.send(
                transcriptions
                        .map(response -> {
                            try {
                                String json = objectMapper.writeValueAsString(response);
                                return session.textMessage(json);
                            } catch (Exception e) {
                                log.error("Error serializing transcription", e);
                                return session.textMessage("{\"error\": \"Serialization error\"}");
                            }
                        })
                        .doOnNext(msg -> log.debug("Sending transcription to client"))
                        .doOnError(error -> log.error("Error sending transcription", error)));

        return Mono.zip(input, output).then();
    }
}