package com.netflix.contentservice.model;

/**
 * Tracks the video processing life cycle
 * FLOW:
 * PENDING -> UPLOADED -> ENCODING->ENCODED-> READY ->FAILED
 */
public enum VideoStatus {
    PENDING,
    UPLOADED,
    ENCODING,
    ENCONDED,
    READY,
    FAILED
}
