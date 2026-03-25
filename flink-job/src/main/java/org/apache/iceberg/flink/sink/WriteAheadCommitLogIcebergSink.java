package org.apache.iceberg.flink.sink;

import com.lineage.WriteAheadCommitLogIcebergOperator;

import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.SupportsCommitter;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.SupportsPreCommitTopology;
import org.apache.flink.streaming.api.connector.sink2.SupportsPreWriteTopology;
import org.apache.flink.streaming.api.connector.sink2.SupportsPostCommitTopology;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;

import org.apache.iceberg.io.WriteResult;

import java.io.IOException;

/**
 * Wrapper around {@link IcebergSink} that injects a {@link WriteAheadCommitLogIcebergOperator}
 * into the pre-commit topology. Mirrors the pattern of
 * {@link com.lineage.WriteAheadCommitLogFileSink} for the FileSink.
 *
 * <p>Usage:
 * <pre>{@code
 * IcebergSink.Builder builder = IcebergSink.forRowData(stream).tableLoader(loader);
 * WriteAheadCommitLogIcebergSink walSink =
 *     WriteAheadCommitLogIcebergSink.create(builder, walPath, "dropped");
 * stream.sinkTo(walSink).uid("DroppedIcebergSink");
 * }</pre>
 *
 * <p>This class lives in the {@code org.apache.iceberg.flink.sink} package because
 * {@code IcebergSink.Builder.build()} and {@code IcebergCommittable} are package-private.
 */
public class WriteAheadCommitLogIcebergSink
        implements Sink<RowData>,
                   SupportsPreWriteTopology<RowData>,
                   SupportsCommitter<IcebergCommittable>,
                   SupportsPreCommitTopology<WriteResult, IcebergCommittable>,
                   SupportsPostCommitTopology<IcebergCommittable> {

    private static final long serialVersionUID = 1L;

    private final IcebergSink delegate;
    private final String commitLogBasePath;
    private final String filePrefix;

    private WriteAheadCommitLogIcebergSink(
            IcebergSink delegate, String commitLogBasePath, String filePrefix) {
        this.delegate = delegate;
        this.commitLogBasePath = commitLogBasePath;
        this.filePrefix = filePrefix;
    }

    /**
     * Creates a WAL-wrapped Iceberg sink from a configured builder.
     * Calls the package-private {@code build()} on the builder.
     */
    public static WriteAheadCommitLogIcebergSink create(
            IcebergSink.Builder builder, String commitLogBasePath, String filePrefix) {
        IcebergSink icebergSink = builder.build();
        return new WriteAheadCommitLogIcebergSink(icebergSink, commitLogBasePath, filePrefix);
    }

    // --- Sink ---

    @Override
    public SinkWriter<RowData> createWriter(InitContext context) throws IOException {
        return delegate.createWriter(context);
    }

    // --- SupportsPreWriteTopology ---

    @Override
    public DataStream<RowData> addPreWriteTopology(DataStream<RowData> inputDataStream) {
        return delegate.addPreWriteTopology(inputDataStream);
    }

    // --- SupportsCommitter ---

    @Override
    public Committer<IcebergCommittable> createCommitter(CommitterInitContext context)
            throws IOException {
        return delegate.createCommitter(context);
    }

    @Override
    public SimpleVersionedSerializer<IcebergCommittable> getCommittableSerializer() {
        return delegate.getCommittableSerializer();
    }

    // --- SupportsPreCommitTopology ---

    @Override
    public SimpleVersionedSerializer<WriteResult> getWriteResultSerializer() {
        return delegate.getWriteResultSerializer();
    }

    @Override
    @SuppressWarnings("unchecked")
    public DataStream<CommittableMessage<IcebergCommittable>> addPreCommitTopology(
            DataStream<CommittableMessage<WriteResult>> writeResults) {

        // Inject WAL operator before the delegate's pre-commit topology
        DataStream<CommittableMessage<WriteResult>> walStream = writeResults
                .transform(
                        "WriteAheadCommitLog-Iceberg",
                        writeResults.getType(),
                        new WriteAheadCommitLogIcebergOperator(commitLogBasePath, filePrefix))
                .setParallelism(writeResults.getParallelism());

        return delegate.addPreCommitTopology(walStream);
    }

    // --- SupportsPostCommitTopology ---

    @Override
    public void addPostCommitTopology(
            DataStream<CommittableMessage<IcebergCommittable>> committables) {
        delegate.addPostCommitTopology(committables);
    }
}
