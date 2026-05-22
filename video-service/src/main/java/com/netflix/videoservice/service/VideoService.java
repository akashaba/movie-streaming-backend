package com.netflix.videoservice.service;

import com.netflix.videoservice.event.VideoUploadEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.IOException;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class VideoService {

    private final S3Client s3Client;
    private final KafkaTemplate<String, VideoUploadEvent> kafkaTemplate;

    @Value("${aws.s3.bucket-name}")
    private String bucketName;

    private static final String VIDEO_UPLOADED_TOPIC = "video.uploaded";

    /**
     * Upload video to AWS s3 and publish the videoUploadEvent to kafka
     * 1. Receive multipart video file
     * 2. Generate unique s3 key
     * 3. upload to s3
     * 4. publish VideoUploadEvent to Kafka
     * 5. Encoding service picks up and start FFmpeg
     * @param movieId
     * @param file
     * @return
     */
    public String uploadVideo(String movieId, MultipartFile file) throws IOException {
        log.info("Starting Video upload for Movie: {} file: {}", movieId, file.getOriginalFilename());
        //Generate unique s3 key for the raw video
        //Format: raw/movieId/UUID_filaName

        String videoKey = "raw/"+movieId+"/"+ UUID.randomUUID()+"_"+file.getOriginalFilename();

        PutObjectRequest putObjectRequest = PutObjectRequest.builder()
                .bucket(bucketName)
                .key(videoKey)
                .contentType(file.getContentType())
                .contentLength(file.getSize())
                .build();
        s3Client.putObject(putObjectRequest,
                RequestBody.fromInputStream(file.getInputStream(), file.getSize()));

        log.info("Video Uploaded to S3 Successfully. Key: {}",videoKey);

        //Publish event to Kafka
        //Encoding Service will consume this and start FFmpeg processing

        VideoUploadEvent videoUploadEvent = new VideoUploadEvent(
                movieId,
                videoKey,
                bucketName,
                file.getOriginalFilename(),
                file.getSize()
        );

        kafkaTemplate.send(VIDEO_UPLOADED_TOPIC, movieId, videoUploadEvent);
        log.info("VideoUploadEvent published for movie: {}",movieId);

        return videoKey;
    }
}
