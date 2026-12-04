package com.likeflow.thumb;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@MapperScan("com.likeflow.thumb.mapper")
@SpringBootApplication
public class LikeFlowApplication {
    public static void main(String[] args) {
        SpringApplication.run(LikeFlowApplication.class, args);
    }
}
