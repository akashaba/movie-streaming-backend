package com.netflix.encodingService.service;

import com.netflix.encodingService.event.VideoEncodedEvent;
import com.netflix.encodingService.event.VideoUploadedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;

@Service
@Slf4j
@RequiredArgsConstructor
public class EncodingService {

    private final S3Client s3Client;
    private final KafkaTemplate<String, VideoEncodedEvent> kafkaTemplate;

    @Value("${aws.s3.bucket-name}")
    private String bucketName;
    @Value("${ffmpeg.path}")
    private String ffmpegPath;
    @Value("${encoding.base-path}")
    private String basePath;

    private static final String VIDEO_ENCODED_TOPIC = "video.encoded";

    //Video qualities to encode
    //Format: resolution, bitrate, height

    private static final List<int[]> VIDEO_QUALITIES = Arrays.asList(
            new int[]{1920, 5000, 1080}, //1080p - 5000k bitrate
            new int[]{1280, 2800, 720}, //720p - 2800k bitrate
            new int[]{854, 1200, 480}, //480p - 1200k bitrate
            new int[]{640, 800, 360} //360p - 800k bitrate
    );

    /**
     * Main encoding pipeline
     * Steps:
     * 1. Download raw video from s3
     * 2. Encode to multiple qualities using ffmpeg
     * 3. Generate Hls playlist (.m3u8) for each quality
     * 4. Create master playlist
     * 5. Upload all encoded files to s3.
     * 6. Publish video encoded to kafka
     * @param event
     */
    public void encodeVideo(VideoUploadedEvent event){
        log.info("Starting encoding platform for movie: {}",event.getMovieId());

        //create a unique path for a movie
        String jobPath = basePath +"/"+event.getMovieId();

        try{
            //Create temp directories
            Files.createDirectories(Paths.get(jobPath));
            Files.createDirectories(Paths.get(jobPath+"/encoded"));

            //Step 1: Download raw video from s3
            String localVideoPath = jobPath+"raw_videos.mp4";
            downloadFromS3(event.getVideoKey(), localVideoPath);
            log.info("Raw video downloaded to: {}", localVideoPath);

            //Step 2 and 3: Encode to multiple qualities and generate Hls
            for (int[] qualities : VIDEO_QUALITIES){
                int width = qualities[0];
                int bitrate = qualities[1];
                int height = qualities[2];

                String qualityDir = jobPath+"/encoded"+height+"p";
                Files.createDirectories(Paths.get(qualityDir));

                encodeToHls(localVideoPath, qualityDir, width, height, bitrate);
                log.info("Encoded {}p successfully", height);
            }

            //Step 4: Generate master playlist
            String masterPlaylistPath = jobPath+"/encoded/master.m3u8";
            generateMasterPlaylist(masterPlaylistPath);
            log.info("Master Playlist generated");

            //Step 5: Upload all resources to s3
            String encodedPrefix = "encoded/"+event.getMovieId()+"/";
            uploadEncodedFilesToS3(jobPath+"/encoded", encodedPrefix);
            log.info("All encoded files uploaded to S3");

            //Step 6: Publish VideoEncodedEvent
            String masterPlaylistKey = encodedPrefix+"master.m3u8";
            String hlsUrl = "https://"+ bucketName + ".s3.amazonaws.com/"+masterPlaylistKey;
            VideoEncodedEvent encodedEvent = new VideoEncodedEvent(
                    event.getMovieId(),
                    hlsUrl,
                    masterPlaylistKey,
                    true,
                    null
            );

            kafkaTemplate.send(VIDEO_ENCODED_TOPIC, event.getMovieId(), encodedEvent);
            log.info("VideoEncodedEvent published for movie: {}",event.getMovieId());
        } catch (Exception e) {
            log.error("Encoding failed for movie: {} - {}", event.getMovieId(), e.getMessage());
            //publish error message
            VideoEncodedEvent encodedEvent = new VideoEncodedEvent(
                    event.getMovieId(),
                    null,
                    null,
                    false,
                    e.getMessage()
            );
            kafkaTemplate.send(VIDEO_ENCODED_TOPIC, event.getMovieId(), encodedEvent);
        }finally {
            //cleanup temp files
            cleanUpTempFiles(jobPath);
        }
    }

    /**
     * Clean up temp files after encoding
     * @param jobPath
     */

    private void cleanUpTempFiles(String jobPath) {
        try {
            Path dirPath = Paths.get(jobPath);
            if (Files.exists(dirPath)){
                Files.walk(dirPath)
                        .sorted(java.util.Comparator.reverseOrder())
                        .map(Path::toFile)
                        .forEach(File::delete);
                log.info("Temp files cleaned up for job: {}", jobPath);
            }

        } catch (IOException e) {
            log.warn("Failed to cleanup temp file: {}", e.getMessage());
        }

    }

    /**
     *
     * @param localDir
     * @param s3Prefix
     */

    private void uploadEncodedFilesToS3(String localDir, String s3Prefix) throws IOException{
        File directory = new File(localDir);
        uploadDirectoryToS3(directory, localDir, s3Prefix);
    }

    /**
     * Uploaded all encoded files back to s3
     * @param dir
     * @param baseDir
     * @param s3Prefix
     */
    private void uploadDirectoryToS3(File dir, String baseDir, String s3Prefix) throws IOException{
        for (File file : dir.listFiles()){
            if (file.isDirectory()){
                uploadDirectoryToS3(file, baseDir, s3Prefix);
            }else {
                String relativePath = file.getAbsolutePath()
                        .substring(baseDir.length()+1)
                        .replace("\\", "/");

                String s3Key = s3Prefix+relativePath;

                String contentType = file.getName().endsWith(".m3u8")
                        ? "application/x-mpegURL"
                        : "video/MP2T";

                PutObjectRequest putObjectRequest = PutObjectRequest.builder()
                        .bucket(bucketName)
                        .key(s3Key)
                        .contentType(contentType)
                        .build();

                s3Client.putObject(putObjectRequest, RequestBody.fromFile(file));
                log.debug("Uploaded: {}",s3Key);
            }
        }
    }

    /**
     * Generate Master HLS playlist that references all quality playlist
     * @param masterPlaylistPath
     */

    private void generateMasterPlaylist(String masterPlaylistPath) throws IOException{
        StringBuilder master = new StringBuilder();
        master.append("#EXTM3U\n");
        master.append("#EXT-X-VERSION:3\n\n");

        //Add each quality to the master playlist
        int[][]qualities ={{1920, 5000, 1080},{1280, 2800, 720},{854, 1200, 480},{640, 800, 360}};

        for (int[]q : qualities){
            int width = q[0];
            int bitrate = q[1];
            int height = q[2];

            master.append("#EXT-X-STREAM-INF:BANDWIDTH=")
                    .append(bitrate*1000)
                    .append(", RESOLUTION=").append(width).append("x").append(height)
                    .append(", CODECS=\"avc1.42e01e,mp4a.40.2\"n");
            master.append(height).append("p/playlist.m3u8\n\n");
        }
        Files.writeString(Paths.get(masterPlaylistPath), master.toString());
    }

    /**
     * Download file from s3 to localpath
     */
    private void downloadFromS3(String s3key, String localPath){
        GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                .bucket(bucketName)
                .key(s3key)
                .build();
        s3Client.getObject(getObjectRequest, Paths.get(localPath));
    }

    /**
     * Encode video to hls using ffmpeg
     *
     * FFmpeg command created
     *  - Multiple .ts segments 10 sec each
     * @param inputPath
     * @param outPutDir
     * @param width
     * @param height
     * @param bitrate
     * @throws IOException
     * @throws InterruptedException
     */
    private void encodeToHls(String inputPath, String outPutDir,
                             int width, int height, int bitrate) throws IOException, InterruptedException {

        String playlistPath = outPutDir+"/playlist.m3u8";
        String segmentPattern = outPutDir+"/segment_%03d.ts";

        //FFmpeg Command for HLS encoding

        List<String> command = Arrays.asList(
                ffmpegPath,
                "-i", inputPath,                         //Input file
                "-vf", "scale=" + width + ":" + height,  //Scale to resolution
                "-c:v", "libx264",                       //Video codec
                "-b:v", bitrate + "k",                   //Video bitrate
                "-c:a", "aac",                           // Audio codec
                "-b:a", "128k",                          //Audio bitrate
                "-hls_time", "10",                       //10 second segment
                "hls_list_size", "0",                    //Keep all segements
                "hls_segment_filename", segmentPattern,  //segment naming
                "-f", "hls",                             //Output format HLS
                playlistPath                             //output playlist
        );

        ProcessBuilder processBuilder = new ProcessBuilder(command);
        processBuilder.redirectErrorStream(true);
        Process process = processBuilder.start();
        int exitCode = process.waitFor();
        if (exitCode!=0){
            throw new RuntimeException("FFmpeg encoding failed with exit code: "+exitCode);
        }
    }
}
