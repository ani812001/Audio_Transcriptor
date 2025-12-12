package com.prepxl.transcription.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.prepxl.transcription.model.AudioChunk;
import com.prepxl.transcription.model.TranscriptionResponse;
import lombok.extern.slf4j.Slf4j;
import okhttp3.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

@Slf4j
@Service
public class GeminiTranscriptionService {

    @Value("${gemini.api.key}")
    private String apiKey;

    @Value("${gemini.api.url}")
    private String apiUrl;

    private final OkHttpClient client = new OkHttpClient();
    private final ObjectMapper objectMapper = new ObjectMapper();

    public Flux<TranscriptionResponse> streamTranscription(Flux<AudioChunk> audioStream) {
        Sinks.Many<TranscriptionResponse> sink = Sinks.many().multicast().onBackpressureBuffer();

        audioStream.subscribe(
                chunk -> processAudioChunk(chunk, sink),
                error -> {
                    log.error("Error in audio stream", error);
                    sink.tryEmitError(error);
                },
                () -> {
                    log.info("Audio stream completed");
                    sink.tryEmitComplete();
                });

        return sink.asFlux();
    }

    private void processAudioChunk(AudioChunk chunk, Sinks.Many<TranscriptionResponse> sink) {
        try {
            // Create request body for Gemini API
            Map<String, Object> requestBody = new HashMap<>();
            Map<String, Object> content = new HashMap<>();

            // Add audio data
            content.put("mimeType", "audio/wav");
            content.put("data", chunk.getAudioData());

            Map<String, Object> parts = new HashMap<>();
            parts.put("inlineData", content);

            requestBody.put("contents", new Object[] {
                    Map.of("parts", new Object[] { parts })
            });

            String jsonBody = objectMapper.writeValueAsString(requestBody);

            RequestBody body = RequestBody.create(
                    jsonBody,
                    MediaType.parse("application/json"));

            Request request = new Request.Builder()
                    .url(apiUrl + "?key=" + apiKey)
                    .post(body)
                    .build();

            client.newCall(request).enqueue(new Callback() {
                @Override
                public void onFailure(Call call, IOException e) {
                    log.error("Gemini API call failed", e);
                    sink.tryEmitError(e);
                }

                @Override
                public void onResponse(Call call, Response response) throws IOException {
                    if (response.isSuccessful() && response.body() != null) {
                        String responseBody = response.body().string();
                        parseAndEmitResponse(responseBody, sink, chunk.getTimestamp());
                    } else {
                        log.error("Gemini API returned error: {}", response.code());
                    }
                }
            });

        } catch (Exception e) {
            log.error("Error processing audio chunk", e);
            sink.tryEmitError(e);
        }
    }

    private void parseAndEmitResponse(String responseBody,
            Sinks.Many<TranscriptionResponse> sink,
            long timestamp) {
        try {
            JsonNode root = objectMapper.readTree(responseBody);
            JsonNode candidates = root.get("candidates");

            if (candidates != null && candidates.isArray() && candidates.size() > 0) {
                JsonNode content = candidates.get(0).get("content");
                if (content != null) {
                    JsonNode parts = content.get("parts");
                    if (parts != null && parts.isArray() && parts.size() > 0) {
                        String text = parts.get(0).get("text").asText();

                        TranscriptionResponse response = new TranscriptionResponse(
                                text,
                                true,
                                timestamp,
                                0.95);

                        sink.tryEmitNext(response);
                    }
                }
            }
        } catch (Exception e) {
            log.error("Error parsing Gemini response", e);
        }
    }
}