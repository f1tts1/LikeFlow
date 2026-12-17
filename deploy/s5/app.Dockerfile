FROM public.ecr.aws/docker/library/eclipse-temurin:21-jre
WORKDIR /app
COPY target/likeflow-6.0.0.jar app.jar
ENTRYPOINT ["java","-jar","/app/app.jar"]
