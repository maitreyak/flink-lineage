package org.apache.iceberg.flink.sink;

import com.lineage.WriteAheadCommitLogIcebergOperator;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;

import java.util.Collections;

/**
 * Builds an Iceberg sink pipeline with a write-ahead commit log operator
 * injected between the stream writer and the files committer.
 *
 * <p>Pipeline: input → IcebergStreamWriter → WAL operator → IcebergFilesCommitter
 *
 * <p>This class lives in the {@code org.apache.iceberg.flink.sink} package to
 * access package-private Iceberg classes ({@code IcebergStreamWriter},
 * {@code IcebergFilesCommitter}).
 */
public final class WriteAheadIcebergSinkBuilder {

    private WriteAheadIcebergSinkBuilder() {}

    /**
     * Builds the Iceberg sink pipeline with WAL injection.
     *
     * @param input             the RowData stream to write
     * @param tableLoader       loader for the Iceberg table
     * @param table             the Iceberg table (already loaded)
     * @param walBasePath       base S3 path for write-ahead commit log CSVs
     * @param walFilePrefix     prefix for WAL CSV filenames (e.g. "dropped")
     * @param writeParallelism  parallelism for the writer operator
     * @return the DataStreamSink for the committer
     */
    public static SingleOutputStreamOperator<?> build(
            DataStream<RowData> input,
            TableLoader tableLoader,
            Table table,
            String walBasePath,
            String walFilePrefix,
            int writeParallelism) {

        RowType flinkRowType = FlinkSchemaUtil.convert(table.schema());

        // RowDataTaskWriterFactory is public in iceberg 1.7.x
        RowDataTaskWriterFactory writerFactory = new RowDataTaskWriterFactory(
                table,
                flinkRowType,
                128L * 1024 * 1024,           // 128 MB target file size
                FileFormat.PARQUET,
                Collections.emptyMap(),        // write properties
                Collections.emptyList(),       // equality field IDs (append-only)
                false);                        // not upsert

        // IcebergStreamWriter is package-private — emits FlinkWriteResult
        IcebergStreamWriter<RowData> streamWriter =
                new IcebergStreamWriter<>(table.name(), writerFactory);

        SingleOutputStreamOperator<FlinkWriteResult> writerStream = input
                .transform(
                        "IcebergStreamWriter",
                        TypeInformation.of(FlinkWriteResult.class),
                        streamWriter)
                .setParallelism(writeParallelism);

        // WAL operator: extracts DataFile paths from FlinkWriteResult and writes CSV
        SingleOutputStreamOperator<FlinkWriteResult> walStream = writerStream
                .transform(
                        "WriteAheadCommitLog-Iceberg",
                        TypeInformation.of(FlinkWriteResult.class),
                        new WriteAheadCommitLogIcebergOperator(walBasePath, walFilePrefix))
                .setParallelism(writeParallelism);

        // IcebergFilesCommitter is package-private — commits snapshots on checkpoint
        IcebergFilesCommitter committer = new IcebergFilesCommitter(
                tableLoader,
                false,                         // overwrite mode
                Collections.emptyMap(),        // snapshot properties
                Runtime.getRuntime().availableProcessors(),
                SnapshotRef.MAIN_BRANCH,       // branch
                table.spec());                 // partition spec

        return walStream
                .transform(
                        "IcebergFilesCommitter",
                        Types.VOID,
                        committer)
                .setParallelism(1)
                .setMaxParallelism(1);
    }
}
