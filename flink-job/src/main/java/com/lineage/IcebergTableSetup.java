package com.lineage;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Creates or loads an Iceberg table using a HadoopCatalog backed by S3.
 */
public final class IcebergTableSetup {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergTableSetup.class);

    private IcebergTableSetup() {}

    public static final Schema ICEBERG_SCHEMA = new Schema(
            Types.NestedField.required(1, "uuid", Types.StringType.get()),
            Types.NestedField.required(2, "timestamp", Types.LongType.get()),
            Types.NestedField.required(3, "kafka_topic", Types.StringType.get()),
            Types.NestedField.required(4, "kafka_partition", Types.IntegerType.get()),
            Types.NestedField.required(5, "kafka_offset", Types.LongType.get()),
            Types.NestedField.required(6, "checkpoint_id", Types.LongType.get()));

    public static final PartitionSpec PARTITION_SPEC = PartitionSpec.builderFor(ICEBERG_SCHEMA)
            .identity("kafka_partition")
            .build();

    /**
     * Build a Hadoop {@link Configuration} that works with S3 (or MinIO via S3A).
     * Reads S3 endpoint and credentials from environment variables when present,
     * falling back to defaults suitable for the local Docker Compose environment.
     */
    public static Configuration buildHadoopConf() {
        Configuration conf = new Configuration();

        // Use S3A filesystem for s3:// and s3a:// schemes
        conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        conf.set("fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");

        boolean isAws = System.getenv("AWS_WEB_IDENTITY_TOKEN_FILE") != null
                || System.getenv("S3_ENDPOINT") == null
                   && System.getenv("AWS_ACCESS_KEY_ID") == null;

        if (isAws) {
            // EKS with IRSA: use web identity token credentials
            conf.set("fs.s3a.aws.credentials.provider",
                    "com.amazonaws.auth.WebIdentityTokenCredentialsProvider");
        } else {
            // Local / Docker Compose: MinIO
            String endpoint = System.getenv().getOrDefault("S3_ENDPOINT", "http://minio:9000");
            conf.set("fs.s3a.endpoint", endpoint);

            String accessKey = System.getenv().getOrDefault("AWS_ACCESS_KEY_ID", "minioadmin");
            String secretKey = System.getenv().getOrDefault("AWS_SECRET_ACCESS_KEY", "minioadmin");
            conf.set("fs.s3a.access.key", accessKey);
            conf.set("fs.s3a.secret.key", secretKey);

            conf.set("fs.s3a.path.style.access", "true");
        }

        return conf;
    }

    public static Table createOrLoadTable(String warehousePath, String database, String tableName) {
        Configuration conf = buildHadoopConf();
        HadoopCatalog catalog = new HadoopCatalog(conf, warehousePath);

        TableIdentifier tableId = TableIdentifier.of(Namespace.of(database), tableName);

        if (!catalog.tableExists(tableId)) {
            LOG.info("Creating Iceberg table {}", tableId);
            return catalog.createTable(tableId, ICEBERG_SCHEMA, PARTITION_SPEC);
        }

        LOG.info("Loading existing Iceberg table {}", tableId);
        return catalog.loadTable(tableId);
    }
}
