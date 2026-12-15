package com.likeflow.thumb;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@MapperScan("com.likeflow.thumb.mapper")
@SpringBootApplication
public class LikeFlowApplication {
    public static void main(String[] args) {
        var context = SpringApplication.run(LikeFlowApplication.class, args);
        var environment = context.getEnvironment();
        String mode = environment.getProperty("likeflow.thumb-mode", "s3");
        String action = environment.getProperty("likeflow." + mode + ".action", "serve");
        if (!"serve".equals(action)) {
            context.close();
        }
    }
}
