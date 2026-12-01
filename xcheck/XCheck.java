import boot.MysqlRecordPrinter;
import cn.rocketbird.dts.kakfa.DTSConsumer;
import com.alibaba.dts.formats.avro.Record;
import com.alibaba.fastjson.JSONObject;
import recordprocessor.AvroDeserializer;

import java.io.File;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;

/**
 * Feeds fixtures through the ORIGINAL Java code path (AvroDeserializer ->
 * MysqlRecordPrinter.recordToJson -> listener logic copied verbatim from
 * DTSConsumer.buildRecordListener) and prints one line per record and filter.
 * Must stay in sync with src/xcheck.rs (FOCUS_TABLES / FOCUS_BUS_IDS / output format).
 */
public class XCheck {
    static final String FOCUS_TABLES = "rb_user,rb_order,,t3,rb_\"q\",表";
    static final String[] FOCUS_BUS_IDS = {"", "1,2,3,null,10086"};

    public static void main(String[] args) throws Exception {
        org.apache.log4j.Logger.getRootLogger().setLevel(org.apache.log4j.Level.OFF);
        File[] files = new File(args[0]).listFiles((d, n) -> n.endsWith(".avro"));
        Arrays.sort(files);
        AvroDeserializer deserializer = new AvroDeserializer();
        try (PrintWriter out = new PrintWriter(new File(args[1]), "UTF-8")) {
            for (File f : files) {
                String idx = f.getName().substring(0, f.getName().length() - 5);
                byte[] bytes = Files.readAllBytes(f.toPath());
                for (String bus : FOCUS_BUS_IDS) {
                    String line;
                    try {
                        // deserialize per filter: TimeAdapter mutates the record in place
                        Record record = deserializer.deserialize(bytes);
                        line = listener(record, bus);
                    } catch (Throwable t) {
                        line = "ERR";
                    }
                    out.print(idx + " [" + bus + "] " + line + "\n");
                }
            }
        }
    }

    // Body of DTSConsumer.buildRecordListener with I/O replaced by return values.
    static String listener(Record record, String focus_bus_ids) {
        JSONObject ret = MysqlRecordPrinter.recordToJson(record);
        Long recordID = (Long) ret.get("recordID");
        if (recordID == null) {
            recordID = -1L;
        }
        String table_name = (String) ret.get("dbTable");
        String send = null;
        if (table_name != null) {
            String[] focus_tables = FOCUS_TABLES.split(",");
            List<String> tables_list = Arrays.asList(focus_tables);
            if (tables_list.contains(table_name)) {
                JSONObject info = new JSONObject();
                info.put("record_ID", recordID);
                info.put("recordTimestamp", ret.get("recordTimestamp"));
                info.put("table", table_name);
                info.put("fields", ret.get("Fields"));
                info.put("optType", ret.get("recordType"));
                if (focus_bus_ids != null && focus_bus_ids.length() != 0) {
                    JSONObject filter_info = DTSConsumer.filter_bus_id(info, focus_bus_ids);
                    if (filter_info != null) {
                        send = String.valueOf(filter_info);
                    }
                } else {
                    send = String.valueOf(info);
                }
            }
        }
        return "ID " + recordID + (send == null ? "" : " SEND " + send);
    }
}
