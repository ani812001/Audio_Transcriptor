package com.prepxl.transcription.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class AudioChunk {
    private String audioData; // Base64 encoded
    private long timestamp;
    private String format;
    private int sampleRate;
}