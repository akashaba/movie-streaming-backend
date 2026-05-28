package com.netflix.encodingService.service;

import com.netflix.encodingService.event.VideoUploadedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class VideoEventConsumer {

    private final EncodingService encodingService;

    /**
     * Listens to video.uploaded kafka topic
     * Trigered when video service uploads a raw video to s3
     *
     * Flow:
     *
     * Video service -> S3 uploaded -> Kafka (video.uploaded)
     *                              -> This consumer
     *                              -> EncodingService -> FFmpeg ->S3
     *                              -> Kafka (Video.emcoded)
     *
     */

    @KafkaListener(
            topics = "video.uploaded",
            groupId = "encoding-service-group"
    )
    public void consumerVideoUploadedEvent(VideoUploadedEvent event){
        log.info("Consumed video uploaded event for movie: {} file:{}",event.getMovieId(), event.getOriginalFileName());
        try {
            encodingService.encodeVideo(event);
        } catch (Exception e) {
            log.error("Failed to process encoding for movie: {} - {}", event.getMovieId(), e.getMessage());
        }
    }
}
