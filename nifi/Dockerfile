# The official NiFi 1.28.1 image ships with Java 11. The course asks for JDK 21,
# which NiFi 1.28 also supports, so we add it and point JAVA_HOME at it.
FROM eclipse-temurin:21-jdk AS jdk

FROM apache/nifi:1.28.1
COPY --from=jdk /opt/java/openjdk /opt/java/jdk21
ENV JAVA_HOME=/opt/java/jdk21
ENV PATH="/opt/java/jdk21/bin:${PATH}"
