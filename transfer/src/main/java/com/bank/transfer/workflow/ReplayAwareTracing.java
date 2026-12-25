package com.bank.transfer.workflow;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerBuilder;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.context.Context;
import io.opentelemetry.opentracingshim.OpenTracingShim;
import io.temporal.workflow.unsafe.WorkflowUnsafe;
import java.util.concurrent.TimeUnit;

/**
 * Temporal'ın izleyicisi (SPEC 22.3.9). Temporal span'leri OpenTracing ile açar; bu sınıf onu
 * Spring'in OpenTelemetry'si üstüne kurar.
 *
 * <p>Temporal SDK, activity span'ini replay'de açmaz ama {@code RunWorkflow} span'ini açar:
 * önbellekten atılan workflow baştan oynatılınca izde ikinci kez görünürdü. Replay'de yeni span
 * yerine kaydedilmeyen, workflow'u başlatanın bağlamını taşıyan bir span verilir; sonraki adımlar
 * aynı izde kalır. Boş bir span verilseydi ayrı bir ize düşerlerdi.
 */
public final class ReplayAwareTracing {

  private static final String RUN_WORKFLOW = "RunWorkflow:";

  private ReplayAwareTracing() {}

  /** Bağlam, Spring'in ayarladığı propagator'larla Temporal başlığına yazılıp okunur. */
  public static io.opentracing.Tracer tracer(OpenTelemetry otel) {
    var propagator = otel.getPropagators().getTextMapPropagator();
    return OpenTracingShim.createTracerShim(
        new ReplayAwareTracerProvider(otel.getTracerProvider()), propagator, propagator);
  }

  private record ReplayAwareTracerProvider(TracerProvider delegate) implements TracerProvider {
    @Override
    public Tracer get(String instrumentationScopeName) {
      return new ReplayAwareTracer(delegate.get(instrumentationScopeName));
    }

    @Override
    public Tracer get(String instrumentationScopeName, String instrumentationScopeVersion) {
      return new ReplayAwareTracer(
          delegate.get(instrumentationScopeName, instrumentationScopeVersion));
    }

    @Override
    public TracerBuilder tracerBuilder(String instrumentationScopeName) {
      return new ReplayAwareTracerBuilder(delegate.tracerBuilder(instrumentationScopeName));
    }
  }

  private record ReplayAwareTracerBuilder(TracerBuilder delegate) implements TracerBuilder {
    @Override
    public TracerBuilder setSchemaUrl(String schemaUrl) {
      return new ReplayAwareTracerBuilder(delegate.setSchemaUrl(schemaUrl));
    }

    @Override
    public TracerBuilder setInstrumentationVersion(String instrumentationScopeVersion) {
      return new ReplayAwareTracerBuilder(
          delegate.setInstrumentationVersion(instrumentationScopeVersion));
    }

    @Override
    public Tracer build() {
      return new ReplayAwareTracer(delegate.build());
    }
  }

  private record ReplayAwareTracer(Tracer delegate) implements Tracer {
    @Override
    public SpanBuilder spanBuilder(String spanName) {
      var builder = delegate.spanBuilder(spanName);
      return spanName.startsWith(RUN_WORKFLOW) ? new ReplaySkippingSpanBuilder(builder) : builder;
    }
  }

  /** Replay'deyse yeni span açmaz, üst bağlamı döner. Önce ada bakılır; bu daha ucuzdur. */
  private static final class ReplaySkippingSpanBuilder implements SpanBuilder {

    private final SpanBuilder delegate;
    private Context parent;
    private boolean noParent;

    ReplaySkippingSpanBuilder(SpanBuilder delegate) {
      this.delegate = delegate;
    }

    @Override
    public Span startSpan() {
      if (!WorkflowUnsafe.isReplaying()) {
        return delegate.startSpan();
      }
      // Başlığı olmayan eski workflow'ların üst bağlamı yoktur; adımları ayrı izde kalır.
      return noParent
          ? Span.wrap(SpanContext.getInvalid())
          : Span.wrap(
              Span.fromContext(parent != null ? parent : Context.current()).getSpanContext());
    }

    @Override
    public SpanBuilder setParent(Context context) {
      parent = context;
      noParent = false;
      delegate.setParent(context);
      return this;
    }

    @Override
    public SpanBuilder setNoParent() {
      parent = null;
      noParent = true;
      delegate.setNoParent();
      return this;
    }

    @Override
    public SpanBuilder addLink(SpanContext spanContext) {
      delegate.addLink(spanContext);
      return this;
    }

    @Override
    public SpanBuilder addLink(
        SpanContext spanContext, io.opentelemetry.api.common.Attributes attributes) {
      delegate.addLink(spanContext, attributes);
      return this;
    }

    @Override
    public SpanBuilder setAttribute(String key, String value) {
      delegate.setAttribute(key, value);
      return this;
    }

    @Override
    public SpanBuilder setAttribute(String key, long value) {
      delegate.setAttribute(key, value);
      return this;
    }

    @Override
    public SpanBuilder setAttribute(String key, double value) {
      delegate.setAttribute(key, value);
      return this;
    }

    @Override
    public SpanBuilder setAttribute(String key, boolean value) {
      delegate.setAttribute(key, value);
      return this;
    }

    @Override
    public <T> SpanBuilder setAttribute(AttributeKey<T> key, T value) {
      delegate.setAttribute(key, value);
      return this;
    }

    @Override
    public SpanBuilder setSpanKind(SpanKind spanKind) {
      delegate.setSpanKind(spanKind);
      return this;
    }

    @Override
    public SpanBuilder setStartTimestamp(long startTimestamp, TimeUnit unit) {
      delegate.setStartTimestamp(startTimestamp, unit);
      return this;
    }
  }
}
