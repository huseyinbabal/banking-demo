package com.bank.mobile;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.Map;
import tools.jackson.databind.json.JsonMapper;

/** Mobil uygulamanın {@code transfer}'i çağıran kodu. */
public final class TransferApi {

  private static final JsonMapper JSON = JsonMapper.shared();

  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
  private final URI baseUrl;

  public TransferApi(URI baseUrl) {
    this.baseUrl = baseUrl;
  }

  public Transfer createTransfer(
      String idempotencyKey, String senderIban, String receiverIban, String amount) {
    var body = Map.of("senderIban", senderIban, "receiverIban", receiverIban, "amount", amount);
    var request =
        HttpRequest.newBuilder(baseUrl.resolve("/transfers"))
            .timeout(Duration.ofSeconds(5))
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", idempotencyKey)
            .POST(BodyPublishers.ofString(JSON.writeValueAsString(body)))
            .build();
    return JSON.readValue(send(request), Transfer.class);
  }

  private String send(HttpRequest request) {
    try {
      var response = http.send(request, BodyHandlers.ofString());
      if (response.statusCode() >= 400) {
        throw new IllegalStateException("Beklenmeyen cevap: " + response.statusCode());
      }
      return response.body();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
