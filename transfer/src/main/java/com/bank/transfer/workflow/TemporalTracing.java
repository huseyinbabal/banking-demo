package com.bank.transfer.workflow;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.MethodDescriptor;
import io.micrometer.core.instrument.binder.grpc.ObservationGrpcClientInterceptor;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.trace.Span;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.spring.boot.TemporalOptionsCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Temporal sunucusuna yapılan çağrılar da izde görünür (SPEC 22.3.9). */
@Configuration(proxyBeanMethods = false)
class TemporalTracing {

  @Bean
  TemporalOptionsCustomizer<WorkflowServiceStubsOptions.Builder> tracedTemporalCalls(
      ObservationRegistry observations) {
    var traced = new ObservationGrpcClientInterceptor(observations);
    return options -> options.addGrpcClientInterceptor(new OnlyInsideATrace(traced));
  }

  /** Worker sunucuyu sürekli yoklar; bir isteğin parçası olmayan çağrılar kendi izini açmaz. */
  private record OnlyInsideATrace(ClientInterceptor traced) implements ClientInterceptor {

    @Override
    public <Q, R> ClientCall<Q, R> interceptCall(
        MethodDescriptor<Q, R> method, CallOptions options, Channel next) {
      return Span.current().getSpanContext().isValid()
          ? traced.interceptCall(method, options, next)
          : next.newCall(method, options);
    }
  }
}
