package com.prepxl.transcription.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class TranscriptionResponse {
    private String text;
    private boolean isFinal;
    private long timestamp;
    private double confidence;
}