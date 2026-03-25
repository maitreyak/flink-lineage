package com.lineage;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.aws.glue.GlueCatalog;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Creates or loads an Iceberg table.
 * Uses AWS Glue Catalog on AWS (EKS/IRSA) and HadoopCatalog locally (Docker Compose).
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

    public static boolean isAwsEnvironment() {
        return System.getenv("AWS_WEB_IDENTITY_TOKEN_FILE") != null
                || System.getenv("S3_ENDPOINT") == null
                   && System.getenv("AWS_ACCESS_KEY_ID") == null;
    }

    /**
     * Build a Hadoop {@link Configuration} for S3 access.
     * AWS uses IRSA web identity; local uses MinIO static credentials.
     */
    public static Configuration buildHadoopConf() {
        Configuration conf = new Configuration();

        conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        conf.set("fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");

        if (isAwsEnvironment()) {
            conf.set("fs.s3a.aws.credentials.provider",
                    "com.amazonaws.auth.WebIdentityTokenCredentialsProvider");
        } else {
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

    /**
     * Build catalog properties for the Iceberg catalog.
     * AWS uses Glue; local uses Hadoop.
     */
    public static Map<String, String> buildCatalogProperties(String warehousePath) {
        Map<String, String> props = new HashMap<>();
        props.put(CatalogProperties.WAREHOUSE_LOCATION, warehousePath);

        if (isAwsEnvironment()) {
            props.put(CatalogProperties.CATALOG_IMPL, GlueCatalog.class.getName());
            props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        }

        return props;
    }

    public static Catalog buildCatalog(String warehousePath) {
        if (isAwsEnvironment()) {
            LOG.info("Using AWS Glue Catalog");
            GlueCatalog catalog = new GlueCatalog();
            catalog.initialize("glue", buildCatalogProperties(warehousePath));
            return catalog;
        } else {
            LOG.info("Using Hadoop Catalog (local)");
            Configuration conf = buildHadoopConf();
            return new HadoopCatalog(conf, warehousePath);
        }
    }

    public static Table createOrLoadTable(String warehousePath, String database, String tableName) {
        Catalog catalog = buildCatalog(warehousePath);

        // Ensure the namespace (database) exists
        Namespace ns = Namespace.of(database);
        if (catalog instanceof org.apache.iceberg.catalog.SupportsNamespaces) {
            org.apache.iceberg.catalog.SupportsNamespaces nsCatalog =
                    (org.apache.iceberg.catalog.SupportsNamespaces) catalog;
            try {
                nsCatalog.loadNamespaceMetadata(ns);
            } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
                LOG.info("Creating namespace {}", ns);
                Map<String, String> nsProps = new HashMap<>();
                nsProps.put("location", warehousePath + "/" + database + ".db");
                nsCatalog.createNamespace(ns, nsProps);
            }
        }

        // For Glue: grant IAM_ALLOWED_PRINCIPALS access so the table is visible to all IAM roles
        if (isAwsEnvironment()) {
            try {
                software.amazon.awssdk.services.glue.GlueClient glueClient =
                        software.amazon.awssdk.services.glue.GlueClient.create();
                software.amazon.awssdk.services.glue.model.GetDatabaseResponse dbResp =
                        glueClient.getDatabase(b -> b.name(database));
                software.amazon.awssdk.services.glue.model.DatabaseInput dbInput =
                        software.amazon.awssdk.services.glue.model.DatabaseInput.builder()
                                .name(database)
                                .locationUri(dbResp.database().locationUri())
                                .createTableDefaultPermissions(
                                        software.amazon.awssdk.services.glue.model.PrincipalPermissions.builder()
                                                .principal(software.amazon.awssdk.services.glue.model.DataLakePrincipal.builder()
                                                        .dataLakePrincipalIdentifier("IAM_ALLOWED_PRINCIPALS")
                                                        .build())
                                                .permissions(software.amazon.awssdk.services.glue.model.Permission.ALL)
                                                .build())
                                .build();
                glueClient.updateDatabase(b -> b.name(database).databaseInput(dbInput));
                LOG.info("Updated Glue database {} with IAM_ALLOWED_PRINCIPALS permissions", database);
            } catch (Exception e) {
                LOG.warn("Could not update Glue database permissions: {}", e.getMessage());
            }
        }

        TableIdentifier tableId = TableIdentifier.of(ns, tableName);

        if (!catalog.tableExists(tableId)) {
            LOG.info("Creating Iceberg table {}", tableId);
            return catalog.createTable(tableId, ICEBERG_SCHEMA, PARTITION_SPEC);
        }

        LOG.info("Loading existing Iceberg table {}", tableId);
        return catalog.loadTable(tableId);
    }
}
