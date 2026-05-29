package com.netflix.streamingservice.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class StreamingResponse {
    private String movieId;
    private String streamingULR;     //presigned HLS playlist url
    private String quality;             //avaliable quality
    private long expiredInMinutes;       //Url expirely time
}
