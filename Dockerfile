# Servislerin ortak dosyası. Derleme katmanı aynıdır, bir kez çalışır; SERVICE yalnızca
# hangi jar'ın alınacağını seçer. Jar mimariden bağımsızdır; derleme bu yüzden hep makinenin kendi
# mimarisinde yapılır, başka mimari için yalnızca son katman hazırlanır.
FROM --platform=$BUILDPLATFORM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q -Dmaven.test.skip=true -pl '!e2e-tests,!mobile-client' package

FROM eclipse-temurin:25-jre-alpine
ARG SERVICE
RUN adduser -D -H app
USER app
COPY --from=build /src/${SERVICE}/target/${SERVICE}-*.jar /app.jar
ENTRYPOINT ["java", "-jar", "/app.jar"]
