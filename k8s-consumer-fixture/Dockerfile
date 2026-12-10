FROM eclipse-temurin:21.0.13_9-jre@sha256:ca73b4d3961703d6d7830a4361f49ef0478f8f28b39defc07bb72f4cc7f834f6
WORKDIR /study
COPY fixture.jar .
COPY lib/ lib/
ENTRYPOINT ["java", "-XX:ActiveProcessorCount=2", "-Xmx192m", "-cp", "fixture.jar:lib/*", "io.github.mostavassoli.streamjack.k8s.PodMain"]
