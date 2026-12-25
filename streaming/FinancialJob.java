package io.liquiditygraph;

import java.time.Duration;
import java.time.Instant;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.*;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.metrics.Counter;
import org.apache.flink.util.Collector;

/** Rolling, not tumbling: final minute-spaced points over (t-window,t]. */
public final class FinancialJob {
  static final ObjectMapper JSON = new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
  static final long MINUTE = 60000L, HOUR = 3600000L;
  static final Set<String> FIELDS = Set.of("event_id","schema_version","timestamp","sender","receiver","amount","currency","category","outcome","scenario","simulation_id");

  static JsonNode parse(String raw) throws Exception {
    if (raw.getBytes(StandardCharsets.UTF_8).length > 65536) throw new IllegalArgumentException("oversized event");
    JsonNode e = JSON.readTree(raw);
    Set<String> fields = new HashSet<>(); e.fieldNames().forEachRemaining(fields::add);
    if (!fields.equals(FIELDS) || !e.path("schema_version").isIntegralNumber() || !e.path("schema_version").canConvertToInt() || e.path("schema_version").asInt()!=1
        || !e.path("amount").isIntegralNumber() || !e.path("amount").canConvertToLong() || e.path("amount").asLong()<=0
        || !e.path("currency").asText().equals("USD") || !Set.of("settled","rejected_insufficient_liquidity").contains(e.path("outcome").asText()))
      throw new IllegalArgumentException("invalid event schema");
    for (String field : List.of("event_id","sender","receiver","simulation_id","category","scenario"))
      if (!e.path(field).isTextual() || !e.path(field).asText().matches("[A-Za-z0-9_-]{1,128}")) throw new IllegalArgumentException("invalid identifier");
    if (e.path("sender").equals(e.path("receiver"))) throw new IllegalArgumentException("self payment");
    time(e); return e;
  }
  static long time(JsonNode e) { return Instant.parse(e.path("timestamp").asText()).toEpochMilli(); }
  static String canonical(JsonNode e) throws Exception { return JSON.writeValueAsString(JSON.convertValue(e, TreeMap.class)); }
  static Map<String,Long> initial() {
    Map<String,Long> result = new TreeMap<>();
    for (int i=0;i<5;i++) result.put(String.format("institution-%03d",i),1000L);
    return result;
  }
  static void settle(JsonNode e, Map<String,Long> balances) {
    String sender=e.path("sender").asText(), receiver=e.path("receiver").asText(); long amount=e.path("amount").asLong();
    if (!balances.containsKey(sender) || !balances.containsKey(receiver)) throw new IllegalArgumentException("unknown bank");
    boolean accepted=balances.get(sender)>=amount;
    if (accepted!=e.path("outcome").asText().equals("settled")) throw new IllegalArgumentException("settlement mismatch");
    if (accepted) { balances.put(sender,Math.subtractExact(balances.get(sender),amount)); balances.put(receiver,Math.addExact(balances.get(receiver),amount)); }
  }
  static List<JsonNode> ordered(Collection<String> raws) throws Exception {
    List<JsonNode> list=new ArrayList<>(); for(String raw:raws) list.add(parse(raw));
    list.sort(Comparator.comparingLong(FinancialJob::time).thenComparing(e->e.path("event_id").asText())); return list;
  }
  static List<String> rows(String simulation,long point,Collection<String> history,Map<String,Long> balances) throws Exception {
    List<JsonNode> events=ordered(history); List<String> result=new ArrayList<>();
    for(String bank:initial().keySet()) {
      Map<String,Object> row=new TreeMap<>(); row.put("schema_version",1); row.put("window_convention","(t-window,t]"); row.put("simulation_id",simulation); row.put("institution_id",bank);
      row.put("prediction_timestamp",Instant.ofEpochMilli(point).toString()); row.put("feature_id",simulation+":"+bank+":"+point); row.put("provenance","synthetic");
      row.put("available_liquidity",balances.get(bank)); row.put("utilization",(1000-balances.get(bank))/1000.0);
      Map<String,Object> windows=new TreeMap<>();
      for(long seconds:new long[]{60,300,900,3600}) {
        long incoming=0,outgoing=0,count=0,rejected=0; List<Long> flows=new ArrayList<>();
        for(JsonNode e:events) {
          if (!Instant.parse(e.path("timestamp").asText()).isAfter(Instant.ofEpochMilli(point-seconds*1000)) || Instant.parse(e.path("timestamp").asText()).isAfter(Instant.ofEpochMilli(point))) continue;
          boolean sender=e.path("sender").asText().equals(bank),receiver=e.path("receiver").asText().equals(bank);
          if (!sender&&!receiver) continue; count++;
          if (!e.path("outcome").asText().equals("settled")) { rejected++; continue; }
          long amount=e.path("amount").asLong();
          if(sender) outgoing=Math.addExact(outgoing,amount); else incoming=Math.addExact(incoming,amount);
          flows.add(sender?amount:-amount);
        }
        double mean=flows.stream().mapToDouble(Long::doubleValue).average().orElse(0),variance=0;
        for(long flow:flows) variance+=(flow-mean)*(flow-mean);
        Map<String,Object> window=new TreeMap<>(); window.put("incoming",incoming);window.put("outgoing",outgoing);
        window.put("net_cash_flow",Math.subtractExact(incoming,outgoing));window.put("rolling_net_outflow",Math.subtractExact(outgoing,incoming));
        window.put("transaction_count",count);window.put("rejected_ratio",count==0?0.0:(double)rejected/count);window.put("volatility",flows.isEmpty()?0.0:Math.sqrt(variance/flows.size()));
        windows.put(Long.toString(seconds),window);
      }
      row.put("windows",windows);result.add(JSON.writeValueAsString(row));
    }
    return result;
  }
  public static final class Rolling extends KeyedProcessFunction<String,String,String> {
    transient MapState<String,String> history;
    transient MapState<String,Long> balances;
    transient ValueState<Long> finalized,nextPoint,size;
    transient Counter late,duplicates,conflicts,invalid,cleaned,computeNanos,computePoints;
    transient long maximumNanos;
    @Override public void open(Configuration config) {
      history=getRuntimeContext().getMapState(new MapStateDescriptor<>("history",String.class,String.class));
      balances=getRuntimeContext().getMapState(new MapStateDescriptor<>("balances",String.class,Long.class));
      finalized=getRuntimeContext().getState(new ValueStateDescriptor<>("finalized",Long.class));
      size=getRuntimeContext().getState(new ValueStateDescriptor<>("history-size",Long.class));
      nextPoint=getRuntimeContext().getState(new ValueStateDescriptor<>("next-point",Long.class));
      computeNanos=getRuntimeContext().getMetricGroup().counter("compute_nanos");computePoints=getRuntimeContext().getMetricGroup().counter("compute_points");
      getRuntimeContext().getMetricGroup().gauge("compute_max_nanos",()->maximumNanos);
      late=getRuntimeContext().getMetricGroup().counter("late_events"); duplicates=getRuntimeContext().getMetricGroup().counter("duplicate_events");
      conflicts=getRuntimeContext().getMetricGroup().counter("conflicting_events");invalid=getRuntimeContext().getMetricGroup().counter("invalid_events");cleaned=getRuntimeContext().getMetricGroup().counter("cleaned_events");
    }
    @Override public void processElement(String raw,Context ctx,Collector<String> out) throws Exception {
      JsonNode e;
      try { e=parse(raw); if(!initial().containsKey(e.path("sender").asText())||!initial().containsKey(e.path("receiver").asText())) throw new IllegalArgumentException("bank"); }
      catch(Exception problem) { invalid.inc();return; }
      long timestamp=time(e);String id=e.path("event_id").asText(),value=canonical(e),old=history.get(id);
      if(old!=null) { if(old.equals(value)) duplicates.inc();else conflicts.inc();return; }
      if(!Instant.parse(e.path("timestamp").asText()).isAfter(Instant.ofEpochMilli(ctx.timerService().currentWatermark())) || (finalized.value()!=null&&!Instant.parse(e.path("timestamp").asText()).isAfter(Instant.ofEpochMilli(finalized.value())))) { late.inc();return; }
      long count=size.value()==null?0:size.value();if(count>=100000)throw new IllegalStateException("bounded history capacity exceeded");
      history.put(id,value);size.update(count+1);
      if(finalized.value()==null) {
        for(Map.Entry<String,Long> entry:initial().entrySet()) balances.put(entry.getKey(),entry.getValue());
        finalized.update(Long.MIN_VALUE); long point=Math.floorDiv(timestamp+MINUTE-1+(Instant.parse(e.path("timestamp").asText()).getNano()%1000000>0?1:0),MINUTE)*MINUTE;
        nextPoint.update(point);ctx.timerService().registerEventTimeTimer(point);
      } else if(nextPoint.value()==null) {long point=Math.floorDiv(timestamp+MINUTE-1+(Instant.parse(e.path("timestamp").asText()).getNano()%1000000>0?1:0),MINUTE)*MINUTE;nextPoint.update(point);ctx.timerService().registerEventTimeTimer(point);}
    }
    @Override public void onTimer(long point,OnTimerContext ctx,Collector<String> out) throws Exception {
      long started=System.nanoTime();
      List<String> retained=new ArrayList<>();for(String value:history.values())retained.add(value);
      Map<String,Long> current=new TreeMap<>();for(Map.Entry<String,Long> entry:balances.entries())current.put(entry.getKey(),entry.getValue());
      for(JsonNode e:ordered(retained)) if(Instant.parse(e.path("timestamp").asText()).isAfter(Instant.ofEpochMilli(finalized.value()))&&!Instant.parse(e.path("timestamp").asText()).isAfter(Instant.ofEpochMilli(point)))settle(e,current);
      for(Map.Entry<String,Long> entry:current.entrySet())balances.put(entry.getKey(),entry.getValue());
      for(String row:rows(ctx.getCurrentKey(),point,retained,current))out.collect(row);
      List<String> expired=new ArrayList<>();for(Map.Entry<String,String> entry:history.entries())if(time(parse(entry.getValue()))<=point-HOUR)expired.add(entry.getKey());
      for(String key:expired) {history.remove(key);cleaned.inc();}
      size.update(size.value()-expired.size());
      finalized.update(point);
      if(size.value()>0) {nextPoint.update(point+MINUTE);ctx.timerService().registerEventTimeTimer(point+MINUTE);}else nextPoint.clear();
      long duration=System.nanoTime()-started;computeNanos.inc(duration);computePoints.inc();maximumNanos=Math.max(maximumNanos,duration);
    }
  }
  public static void main(String[] args) throws Exception {
    if(args[0].equals("reference")) {
      Map<String,String> unique=new HashMap<>();for(String raw:Files.readAllLines(Path.of(args[1]))) {JsonNode e=parse(raw);String old=unique.putIfAbsent(e.path("event_id").asText(),canonical(e));if(old!=null&&!old.equals(canonical(e)))throw new IllegalArgumentException("conflict");}
      long point=Instant.parse(args[2]).toEpochMilli();Map<String,Long> balances=initial();
      for(JsonNode e:ordered(unique.values()))if(!Instant.parse(e.path("timestamp").asText()).isAfter(Instant.ofEpochMilli(point)))settle(e,balances);
      for(String row:rows("reference",point,unique.values(),balances))System.out.println(row);return;
    }
    String brokers=args[0],input=args[1],output=args[2]; Set<String> simulations=Set.of(args[3].split(","));
    if(simulations.isEmpty()||simulations.size()>8)throw new IllegalArgumentException("bounded simulations required");
    StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();env.setParallelism(1);env.getConfig().setAutoWatermarkInterval(200);env.enableCheckpointing(2000,CheckpointingMode.EXACTLY_ONCE);
    env.getCheckpointConfig().setCheckpointStorage("file:///state/checkpoints");env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
    env.setRestartStrategy(RestartStrategies.noRestart());
    KafkaSource<String> source=KafkaSource.<String>builder().setBootstrapServers(brokers).setTopics(input).setGroupId("liquiditygraph-flink-m31").setStartingOffsets(OffsetsInitializer.earliest()).setValueOnlyDeserializer(new SimpleStringSchema()).build();
    // Parse timestamps before watermarking; invalid input cannot advance the watermark.
    env.fromSource(source,WatermarkStrategy.noWatermarks(),"transactions").uid("transactions")
      .filter(raw->{try{return simulations.contains(parse(raw).path("simulation_id").asText());}catch(Exception invalid){return false;}})
      .assignTimestampsAndWatermarks(WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(2)).withTimestampAssigner((raw,ignored)->{try{return time(parse(raw));}catch(Exception e){throw new IllegalArgumentException(e);}}))
      .keyBy(raw->{try{return parse(raw).path("simulation_id").asText();}catch(Exception e){throw new IllegalArgumentException(e);}})
      .process(new Rolling()).uid("rolling")
      .sinkTo(KafkaSink.<String>builder().setBootstrapServers(brokers).setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder().setTopic(output).setKeySerializationSchema(raw->{try{return JSON.readTree(raw).path("feature_id").asText().getBytes(StandardCharsets.UTF_8);}catch(Exception e){throw new IllegalArgumentException(e);}}).setValueSerializationSchema(new SimpleStringSchema()).build()).build()).uid("features");
    env.execute("LiquidityGraph rolling financial features");
  }
}
