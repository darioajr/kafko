import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serializer;

/** Writes one record per argument, each "topic" or "topic,setting=value,...". */
public class Writer {
  static final String ORDER = """
      {"type":"record","name":"Order","namespace":"shop","fields":[
        {"name":"id","type":"long"},
        {"name":"note","type":["null","string"]},
        {"name":"total","type":{"type":"record","name":"Money","fields":[{"name":"cents","type":"long"}]}}]}""";

  public static void main(String[] args) throws Exception {
    Schema schema = new Schema.Parser().parse(ORDER);
    GenericRecord money = new GenericData.Record(schema.getField("total").schema());
    money.put("cents", 99L);
    GenericRecord order = new GenericData.Record(schema);
    order.put("id", 7L);
    order.put("note", "hi");
    order.put("total", money);
    for (int i = 2; i < args.length; i++) {
      String[] spec = args[i].split(",");
      Map<String, Object> config = new HashMap<>();
      config.put("bootstrap.servers", args[0]);
      config.put("apicurio.registry.url", args[1]);
      config.put("apicurio.registry.auto-register", "true");
      for (int j = 1; j < spec.length; j++) {
        String[] setting = spec[j].split("=", 2);
        config.put("apicurio.registry." + setting[0], setting[1]);
      }
      try (Serializer<Object> key = serializer(config, true);
          Serializer<Object> value = serializer(config, false);
          KafkaProducer<Object, Object> producer = new KafkaProducer<>(config, key, value)) {
        producer.send(new ProducerRecord<>(spec[0], money, order)).get();
      }
    }
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static Serializer<Object> serializer(Map<String, Object> config, boolean key) {
    Serializer<Object> s = (Serializer) new AvroKafkaSerializer();
    s.configure(config, key);
    return s;
  }
}
