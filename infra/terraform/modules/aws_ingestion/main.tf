# =============================================================================
# AWS ingestion plane: DMS -> S3 -> Glue (batch) and Kinesis -> Firehose (stream).
# Every component is a dumb, replayable pipe — no business logic lives here.
# -----------------------------------------------------------------------------
# Sibling files (not shown): variables.tf (inputs), iam.tf (least-privilege roles
# for DMS/Glue/Firehose/Kinesis), snowpipe.tf (SQS queues + S3 notifications that
# feed Snowpipe AUTO_INGEST), outputs.tf (bucket ARNs, stream ARN, EFO ARN).
# =============================================================================

# --- Raw landing bucket -------------------------------------------------------
resource "aws_s3_bucket" "raw" {
  bucket = "mochi-${var.env}-raw"
}

# WHY versioning: RAW is immutable and errors are fixed by replaying from S3, not by
# updating Snowflake. Versioning makes every object addressable for backfills and
# protects against accidental overwrite/deletion.
resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "aws:kms" }
  }
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# WHY tiering per prefix: batch_parquet is the *source of truth for replay*, so it
# retains longest (400d) and transitions to IA (cheap reads for reprocessing) before
# Glacier. Raw CSV (batch/) and events/ are transient: cold after 30d, gone after 365d.
resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id
  rule {
    id     = "batch-csv-cold"
    status = "Enabled"
    filter { prefix = "batch/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER"
    }
    expiration { days = 365 }
  }
  rule {
    id     = "batch-parquet-replay"
    status = "Enabled"
    filter { prefix = "batch_parquet/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    expiration { days = 400 }
  }
  rule {
    id     = "events-cold"
    status = "Enabled"
    filter { prefix = "events/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    expiration { days = 365 }
  }
}

# --- DMS: RDS Postgres -> S3 (full-load-and-cdc) -----------------------------
resource "aws_dms_replication_instance" "main" {
  replication_instance_id    = "mochi-${var.env}-dms"
  replication_instance_class = "dms.c5.large"
  allocated_storage          = 200
  engine_version             = "3.5.3"
  multi_az                   = true
  publicly_accessible        = false
  vpc_security_group_ids     = [var.dms_security_group_id]
  tags                       = var.tags
}

resource "aws_dms_endpoint" "source_postgres" {
  endpoint_id   = "mochi-${var.env}-rds-postgres"
  endpoint_type = "source"
  engine_name   = "postgres"
  postgres_settings {
    database_name = var.rds_database_name
    username      = var.rds_username
    password      = data.aws_secretsmanager_secret_version.rds.secret_string
    server_name   = var.rds_server_name
    port          = 5432
    ssl_mode      = "require"
    # WHY pgoutput + a named slot: pgoutput is the modern logical-decoding plugin
    # (test_decoding is deprecated); a dedicated slot keeps WAL from being recycled
    # before DMS reads it, preventing silent CDC gaps during slow periods.
    plugin_name         = "pgoutput"
    slot_name           = "mochi_cdc"
    heartbeat_frequency = 30
  }
  tags = var.tags
}

resource "aws_dms_endpoint" "target_s3" {
  endpoint_id   = "mochi-${var.env}-s3"
  endpoint_type = "target"
  engine_name   = "s3"
  s3_settings {
    service_access_role_arn = var.dms_service_role_arn
    bucket_name             = aws_s3_bucket.raw.id
    bucket_folder           = "batch"
    data_format             = "csv"
    csv_delimiter           = ","
    csv_row_delimiter       = "\\n"
    # WHY IncludeOpForFullLoad: the full load then emits Op='I' for every row, so full
    # load and CDC produce a *uniform* I/U/D format — downstream treats them identically.
    include_op_for_full_load = true
    timestamp_column_name    = "_ingest_ts"
    # DMS date partitioning is YYYYMMDDHH (not Hive-style). Glue normalizes to true
    # dt=/hour= partitions; DMS itself cannot emit Hive-style partition names.
    date_partition_enabled   = true
    date_partition_sequence  = "YYYYMMDDHH"
    date_partition_delimiter = "NONE"
  }
  tags = var.tags
}

data "aws_secretsmanager_secret_version" "rds" {
  secret_id = var.rds_password_secret_arn
}

# 3 full-load-and-cdc tasks, one per source schema (sales 22 / crm 8 / catalog 4).
locals {
  dms_tasks = { sales = "sales", crm = "crm", catalog = "catalog" }
}

resource "aws_dms_replication_task" "cdc" {
  for_each = local.dms_tasks

  replication_task_id      = "mochi-${var.env}-cdc-${each.key}"
  replication_instance_arn = aws_dms_replication_instance.main.replication_instance_arn
  source_endpoint_arn      = aws_dms_endpoint.source_postgres.endpoint_arn
  target_endpoint_arn      = aws_dms_endpoint.target_s3.endpoint_arn
  migration_type           = "full-load-and-cdc"

  table_mappings = jsonencode({
    rules = [{
      rule-type      = "selection"
      rule-id        = "1"
      rule-name      = each.key
      object-locator = { "schema-name" = each.value, "table-name" = "%" }
      rule-action    = "include"
    }]
  })

  replication_task_settings = jsonencode({
    # Full-load parallelism for the 22-table sales schema; CDC applies serially to
    # preserve per-key ordering that the downstream QUALIFY ROW_NUMBER() dedup relies on.
    FullLoadSettings = { MaxFullLoadSubTasks = 8, TargetTablePrepMode = "DO_NOTHING" }
    Logging          = { EnableLogging = true }
  })

  tags = var.tags
}

# --- Glue: DMS CSV -> Parquet (Job Bookmarks for incremental tracking) --------
resource "aws_glue_job" "dms_csv_to_parquet" {
  name              = "mochi-${var.env}-dms-csv-to-parquet"
  role_arn          = var.glue_service_role_arn
  glue_version      = "4.0" # Spark 3.3, Python 3.10
  worker_type       = "G.1X"
  number_of_workers = 4
  timeout           = 60
  # WHY max_retries=1: the job is bookmark-idempotent (re-running is safe), so a single
  # retry covers transient S3/network failures without multiplying DPU cost.
  max_retries = 1

  command {
    name            = "glueetl"
    script_location = "s3://mochi-${var.env}-artifacts/glue/dms_csv_to_parquet.py"
    python_version  = "3"
  }

  default_arguments = {
    # WHY job-bookmark-enable: Glue tracks consumed S3 files per transformation_ctx,
    # giving resumable incremental reads with no external state/DB. This is the only
    # "state" in the ingestion plane.
    "--job-bookmark-option" = "job-bookmark-enable"
    "--enable-metrics"      = "true"
    "--manifest_uri"        = "s3://mochi-${var.env}-artifacts/glue/manifest.json"
    "--source_prefix"       = "s3://mochi-${var.env}-raw"
    "--target_prefix"       = "s3://mochi-${var.env}-raw"
  }
}

# --- Kinesis: 24 shards + Enhanced Fan-Out (alert lane) ----------------------
resource "aws_kinesis_stream" "events" {
  name             = "mochi-${var.env}-events"
  shard_count      = 24
  retention_period = 24 # hours — enough to rewind/replay a full day of events

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
  tags = var.tags
}

# WHY 24 shards: ~5k events/s * 1KB = ~5 MB/s ingest. One shard = 1 MB/s write, so ~6
# shards meets throughput; 24 gives 4x headroom for peak-hour bursts at ~$0.36/hr.
# Reviewed monthly against CloudWatch WriteProvisionedThroughputExceeded.
# WHY EFO: shared consumers are throttled to 2 MB/s *per consumer*; Enhanced Fan-Out
# gives the alert Lambda a dedicated 2 MB/s *per shard* pipe (~70ms end-to-end). The
# Firehose lane uses a standard consumer — its SLA is minutes, not milliseconds.
resource "aws_kinesis_stream_consumer" "alert_efo" {
  name       = "mochi-${var.env}-events-alert-efo"
  stream_arn = aws_kinesis_stream.events.arn
}

# --- Firehose: Kinesis -> Lambda enrich -> Dynamic Partition -> Parquet -------
resource "aws_kinesis_firehose_delivery_stream" "events" {
  name        = "mochi-${var.env}-events-firehose"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.events.arn
    role_arn           = var.firehose_service_role_arn
  }

  extended_s3_configuration {
    role_arn            = var.firehose_service_role_arn
    bucket_arn          = aws_s3_bucket.raw.arn
    prefix              = "events/"
    error_output_prefix = "firehose_errors/events/!{firehose:error-output-type}/"

    # WHY 128MB buffer + 120s interval: buffer size is the *primary* trigger for
    # high-volume partitions (bigger Parquet files = faster Snowpipe + better pruning),
    # while the 120s interval bounds low-volume partitions so warehouse freshness stays
    # at p95 < 5m. (The ~70ms SLA is served by the EFO lane, not here.)
    buffer_size     = 128
    buffer_interval = 120

    processing_configuration {
      enabled = true
      processors {
        type = "Lambda"
        parameters {
          parameter_name  = "LambdaArn"
          parameter_value = var.transform_lambda_arn
        }
        parameters {
          parameter_name  = "NumberOfRetries"
          parameter_value = "3"
        }
      }
    }

    dynamic_partitioning_configuration {
      enabled        = true
      retry_duration = 300
    }

    # Native Parquet conversion via a Glue Data Catalog table. The catalog table
    # (mochi_events.raw_events) is a flat all-string union schema across the 5 topics;
    # nested payloads are stored as a JSON string and parsed in Snowflake (PARSE_JSON).
    data_format_conversion_configuration {
      enabled = true
      input_format_configuration {
        deserializer { open_x_json_ser_de {} }
      }
      output_format_configuration {
        serializer { parquet_ser_de {} }
      }
      schema_configuration {
        role_arn      = var.firehose_service_role_arn
        database_name = "mochi_events"
        table_name    = "raw_events"
        region        = var.aws_region
        version_id    = "LATEST"
      }
    }

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = "/aws/kinesisfirehose/mochi-${var.env}-events-firehose"
      log_stream_name = "delivery"
    }
  }

  tags = var.tags
}
