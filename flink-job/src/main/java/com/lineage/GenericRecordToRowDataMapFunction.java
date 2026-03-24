package com.lineage;

import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

/**
 * Converts an Avro {@link GenericRecord} (with the enriched event schema)
 * to Flink {@link RowData} for the Iceberg sink.
 *
 * <p>Field order matches {@link IcebergTableSetup#ICEBERG_SCHEMA}:
 * uuid, timestamp, kafka_topic, kafka_partition, kafka_offset, checkpoint_id.
 */
public class GenericRecordToRowDataMapFunction implements MapFunction<GenericRecord, RowData> {

    private static final long serialVersionUID = 1L;

    @Override
    public RowData map(GenericRecord record) {
        GenericRowData row = new GenericRowData(6);
        row.setField(0, StringData.fromString(record.get("uuid").toString()));
        row.setField(1, (long) record.get("timestamp"));
        row.setField(2, StringData.fromString(record.get("kafka_topic").toString()));
        row.setField(3, (int) record.get("kafka_partition"));
        row.setField(4, (long) record.get("kafka_offset"));
        row.setField(5, (long) record.get("checkpoint_id"));
        return row;
    }
}
