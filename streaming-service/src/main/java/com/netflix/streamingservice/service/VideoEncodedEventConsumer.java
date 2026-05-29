package com.netflix.streamingservice.service;

import com.netflix.streamingservice.event.VideoEncodedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class VideoEncodedEventConsumer {

    private final RedisTemplate<String, String> redisTemplate;
    private static final String MASTER_PLAYLIST_KEY_PREFIX = "streaming:playlist:";

    /**
     * Listens to video.encoding kafka topic
     * Stores master playlist key in Redis when encoding is complete
     * this allows Streaming to quickly find playlist key by movie id
     */

    @KafkaListener(
            topics = "video.encoded",
            groupId = "streaming-service-group"
    )
    public void consumeVideoEncodedEvent(VideoEncodedEvent event){
        log.info("Consumed VideoEncodedEvent for movie: {} success: {}", event.getMovieId(), event.isSuccess());

        if (event.isSuccess()){
            //Store master playlist key in redis
            String cacheKey = MASTER_PLAYLIST_KEY_PREFIX + event.getMovieId();
            redisTemplate.opsForValue().set(cacheKey, event.getMasterPlayListKey());
            log.info("Master playlist key stored in redis for movie: {}", event.getMovieId());
        }else {
            log.error("Encoding failed for movie: {} - {}", event.getMovieId(), event.getErrorMessage());
        }

    }
}
