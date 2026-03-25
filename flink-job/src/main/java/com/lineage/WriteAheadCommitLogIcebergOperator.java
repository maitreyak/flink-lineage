package com.lineage;

import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.io.WriteResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.UUID;

/**
 * Operator that intercepts Iceberg {@link WriteResult} committable messages
 * in the pre-commit topology, extracts data file paths, and writes them as
 * CSV entries to the write-ahead commit log.
 *
 * <p>Mirrors the pattern of {@link WriteAheadCommitLogOperator} for the FileSink.
 * All committable messages are forwarded unchanged.
 */
public class WriteAheadCommitLogIcebergOperator
        extends AbstractStreamOperator<CommittableMessage<WriteResult>>
        implements OneInputStreamOperator<CommittableMessage<WriteResult>,
                                          CommittableMessage<WriteResult>> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(WriteAheadCommitLogIcebergOperator.class);

    private final String commitLogBasePath;
    private final String filePrefix;

    private transient int subtaskIndex;

    public WriteAheadCommitLogIcebergOperator(String commitLogBasePath, String filePrefix) {
        this.commitLogBasePath = commitLogBasePath;
        this.filePrefix = filePrefix;
    }

    @Override
    public void open() throws Exception {
        super.open();
        subtaskIndex = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
    }

    @Override
    @SuppressWarnings("unchecked")
    public void processElement(StreamRecord<CommittableMessage<WriteResult>> element) throws Exception {
        CommittableMessage<WriteResult> message = element.getValue();

        if (message instanceof CommittableWithLineage) {
            CommittableWithLineage<WriteResult> cwl =
                    (CommittableWithLineage<WriteResult>) message;
            WriteResult writeResult = cwl.getCommittable();
            long checkpointId = cwl.getCheckpointIdOrEOI();
            long commitTimestamp = System.currentTimeMillis();

            for (DataFile dataFile : writeResult.dataFiles()) {
                String path = dataFile.path().toString();
                writeCsv(checkpointId, path, commitTimestamp);
                LOG.info("Wrote WAL entry: checkpoint={} path={}", checkpointId, path);
            }
        }

        output.collect(element);
    }

    private void writeCsv(long checkpointId, String s3Key, long commitTimestamp) throws Exception {
        Instant instant = Instant.ofEpochMilli(commitTimestamp);
        ZonedDateTime zdt = instant.atZone(ZoneOffset.UTC);
        String datePart = String.format("%02d-%02d-%d/%02d/%02d",
                zdt.getMonthValue(), zdt.getDayOfMonth(), zdt.getYear(),
                zdt.getHour(), zdt.getMinute());
        String filePath = String.format("%s/%s/%s-subtask-%d-%s.csv",
                commitLogBasePath, datePart, filePrefix, subtaskIndex,
                UUID.randomUUID());

        StringBuilder csv = new StringBuilder();
        csv.append("checkpoint_id,s3_key,commit_timestamp\n");
        csv.append(checkpointId)
           .append(',')
           .append(s3Key)
           .append(',')
           .append(commitTimestamp)
           .append('\n');

        Path fsPath = new Path(filePath);
        FileSystem fs = fsPath.getFileSystem();
        try (OutputStream out = fs.create(fsPath, FileSystem.WriteMode.OVERWRITE)) {
            out.write(csv.toString().getBytes(StandardCharsets.UTF_8));
        }
    }
}
