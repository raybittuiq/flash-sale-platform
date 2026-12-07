/**
 * Flash Sale Platform — Infrastructure as Code
 *
 * This is a structural placeholder showing the resource topology.
 * Fill in variable values via terraform.tfvars or environment variables.
 * No secrets should be hardcoded here — use AWS Secrets Manager or Vault.
 *
 * Defined below:
 *   - ElastiCache Redis, inventory cluster (counters, holds, idempotency keys); /reserve rate-limit
 *     counters and sessions live in separate stores so they never touch the inventory primary
 *   - ElastiCache Redis, separate waiting-room cluster (24 primaries; keeps the queue
 *     from ever slowing inventory decrements)
 *   - MSK (Managed Kafka) cluster (order.created topic)
 *   - RDS PostgreSQL Multi-AZ (orders source of truth)
 *
 * Shown only as commented-out placeholders or not modelled here:
 *   - EKS node groups (reservation service, order worker, waiting room service)
 *   - CloudFront, the API gateway entry point and Route 53 latency routing
 *   - Cross-region replication (ElastiCache Global Datastore, MSK MirrorMaker, RDS cross-region replica)
 *   - Kafka topics: order.created (64 partitions, RF 3) is created by a bootstrap job, because auto-create is off
 *     and the AWS provider does not manage topics
 *
 * The Redis auth tokens and database credentials are read from Secrets Manager, which
 * places them in Terraform state: keep the state backend encrypted and access-controlled.
 */

terraform {
  required_version = ">= 1.7"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  backend "s3" {
    # Fill via backend config file — do not hardcode bucket/key/region here.
    # terraform init -backend-config=backend.hcl
  }
}

provider "aws" {
  region = var.aws_region
}

# ─── VPC ───
# In production: use a shared VPC module. Placeholder here.
data "aws_vpc" "main" {
  id = var.vpc_id
}

data "aws_subnets" "private" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.main.id]
  }
  tags = {
    Tier = "private"
  }
}

# ─── EKS Cluster ───
# Placeholder: use the official terraform-aws-modules/eks module in production.
# module "eks" {
#   source          = "terraform-aws-modules/eks/aws"
#   cluster_name    = "${var.project_name}-${var.environment}"
#   cluster_version = "1.30"
#   vpc_id          = data.aws_vpc.main.id
#   subnet_ids      = data.aws_subnets.private.ids
#
#   node_groups = {
#     reservation_service = {
#       desired_size = 50
#       min_size     = 50   # peak-hour floor; 20 off-peak is not modelled here
#       max_size     = 500  # pre-warmed ceiling for 250x spike
#       instance_types = ["c6i.xlarge"]
#     }
#     order_worker = {
#       desired_size = 10
#       min_size     = 10
#       max_size     = 64   # one consumer per partition at most
#       instance_types = ["m6i.large"]
#     }
#   }
# }

# ─── ElastiCache Redis Cluster ───
# Cluster mode on, and never evict: a counter, hold or idempotency key silently evicted
# under memory pressure would break the no-oversell and no-double-charge guarantees.
resource "aws_elasticache_parameter_group" "cluster_noeviction" {
  name   = "${var.project_name}-${var.environment}-cluster-noeviction"
  family = "redis7"

  parameter {
    name  = "cluster-enabled"
    value = "yes"
  }

  parameter {
    name  = "maxmemory-policy"
    value = "noeviction"
  }
}

resource "aws_elasticache_replication_group" "inventory" {
  replication_group_id = "${var.project_name}-${var.environment}-inventory"
  description          = "Inventory counters, holds, idempotency keys"
  engine_version       = "7.1"
  parameter_group_name = aws_elasticache_parameter_group.cluster_noeviction.name

  # Automatic backups (RDS-style snapshots). AOF is not available with Multi-AZ automatic failover;
  # the counter is re-derivable from PSP charges, so a snapshot is a convenience, not the source of truth.
  snapshot_retention_limit = 1
  snapshot_window          = "03:00-04:00"

  node_type                  = "cache.r7g.xlarge" # sized for command throughput, not memory: the keyspace is small
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true

  # Auth token sourced from AWS Secrets Manager — never hardcoded.
  auth_token = data.aws_secretsmanager_secret_version.redis_auth.secret_string

  subnet_group_name  = aws_elasticache_subnet_group.main.name
  security_group_ids = [aws_security_group.redis.id]

  # Cluster mode: idempotency keys spread across shards; the
  # counter, holds and expiry index of one drop share a {drop_id} hash tag and so live on one.
  num_node_groups         = 6 # 6 shards; each shard primary + replica
  replicas_per_node_group = 1

  tags = local.common_tags
}

# Waiting room: write-throughput bound (ZADD NX), so it scales by primary count.
# The join script runs four commands, so a primary sustains ~60K joins/s: 24 primaries = ~1.4M/s,
# ~0.8M/s after uneven hashing of 128 keys (the busiest primary carries up to ~2x the mean), against
# the 500K/s peak join rate. ~1.5 GB of data in total.
resource "aws_elasticache_replication_group" "waiting_room" {
  replication_group_id = "${var.project_name}-${var.environment}-waiting-room"
  description          = "Waiting room sorted sets (128 logical shards)"
  engine_version       = "7.1"
  parameter_group_name = aws_elasticache_parameter_group.cluster_noeviction.name

  node_type                  = "cache.r7g.large"
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true

  auth_token = data.aws_secretsmanager_secret_version.waiting_room_redis_auth.secret_string

  subnet_group_name  = aws_elasticache_subnet_group.main.name
  security_group_ids = [aws_security_group.redis.id]

  num_node_groups         = 24
  replicas_per_node_group = 1

  tags = local.common_tags
}

resource "aws_elasticache_subnet_group" "main" {
  name       = "${var.project_name}-${var.environment}-redis"
  subnet_ids = data.aws_subnets.private.ids
}

# ─── MSK (Managed Kafka) ───
# Broker settings the design relies on: ADR 002 assumes replication factor 3, min.insync.replicas=2
# (with producer acks=all) and 7-day retention; these are set here rather than left to defaults.
resource "aws_msk_configuration" "orders" {
  name           = "${var.project_name}-${var.environment}-orders"
  kafka_versions = ["3.6.0"]

  server_properties = <<-PROPS
    default.replication.factor=3
    min.insync.replicas=2
    auto.create.topics.enable=false
    unclean.leader.election.enable=false
    log.retention.hours=168
  PROPS
}

resource "aws_msk_cluster" "orders" {
  cluster_name           = "${var.project_name}-${var.environment}-orders"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 6 # 2 brokers per AZ; 3 AZs

  broker_node_group_info {
    instance_type  = "kafka.m5.4xlarge"
    client_subnets = data.aws_subnets.private.ids
    storage_info {
      ebs_storage_info {
        volume_size = 1000 # GB
      }
    }
    security_groups = [aws_security_group.kafka.id]
  }

  # Producers and consumers authenticate with IAM roles (SASL/IAM, port 9098) over TLS; there is no
  # unauthenticated access, so a stray host in the app security group cannot produce to order.created.
  client_authentication {
    sasl {
      iam = true
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.orders.arn
    revision = aws_msk_configuration.orders.latest_revision
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  tags = local.common_tags
}

# ─── RDS PostgreSQL Multi-AZ ───
resource "aws_db_instance" "orders" {
  identifier            = "${var.project_name}-${var.environment}-orders"
  engine                = "postgres"
  engine_version        = "16.2"
  instance_class        = "db.r7g.2xlarge"
  storage_type          = "gp3"
  allocated_storage     = 500  # GB
  max_allocated_storage = 1000 # GB; enables storage autoscaling
  deletion_protection   = true

  # With deletion protection a destroy must be intentional; when it happens a final snapshot is taken.
  skip_final_snapshot       = false
  final_snapshot_identifier = "${var.project_name}-${var.environment}-orders-final"
  storage_encrypted         = true

  multi_az                = true
  backup_retention_period = 7
  backup_window           = "03:00-04:00"
  maintenance_window      = "sun:05:00-sun:06:00"

  # Credentials from Secrets Manager — never hardcoded.
  username = jsondecode(data.aws_secretsmanager_secret_version.db_credentials.secret_string)["username"]
  password = jsondecode(data.aws_secretsmanager_secret_version.db_credentials.secret_string)["password"]

  vpc_security_group_ids = [aws_security_group.rds.id]
  db_subnet_group_name   = aws_db_subnet_group.main.name

  # Performance Insights for query analysis during drops.
  performance_insights_enabled = true

  # synchronous_commit = on (see the parameter group): every committed order is durable.
  # Orders are written by the Order Worker, off the reservation hot path.
  parameter_group_name = aws_db_parameter_group.postgres_orders.name

  tags = local.common_tags
}

resource "aws_db_parameter_group" "postgres_orders" {
  name   = "${var.project_name}-${var.environment}-orders"
  family = "postgres16"

  parameter {
    name  = "synchronous_commit"
    value = "on"
  }

  # Static parameters: applied at the next reboot. Order Workers connect through PgBouncer.
  parameter {
    name         = "max_connections"
    value        = "500"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "shared_buffers"
    value        = "{DBInstanceClassMemory/32768}" # 25% of instance memory, in 8 KB pages
    apply_method = "pending-reboot"
  }
}

resource "aws_db_subnet_group" "main" {
  name       = "${var.project_name}-${var.environment}-rds"
  subnet_ids = data.aws_subnets.private.ids
}

# ─── Security Groups (placeholder) ───
resource "aws_security_group" "redis" {
  name   = "${var.project_name}-${var.environment}-redis"
  vpc_id = data.aws_vpc.main.id

  ingress {
    from_port       = 6379
    to_port         = 6379
    protocol        = "tcp"
    description     = "Redis from EKS nodes"
    security_groups = [var.app_security_group_id]
  }

  tags = local.common_tags
}

resource "aws_security_group" "kafka" {
  name   = "${var.project_name}-${var.environment}-kafka"
  vpc_id = data.aws_vpc.main.id

  ingress {
    from_port       = 9098
    to_port         = 9098
    protocol        = "tcp"
    description     = "Kafka (TLS, IAM-authenticated) from EKS nodes"
    security_groups = [var.app_security_group_id]
  }

  # Broker-to-broker replication. Terraform removes the default allow-all egress rule, so the
  # brokers need an explicit self ingress and egress or they cannot replicate.
  ingress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    description = "Broker to broker"
    self        = true
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    description = "Broker to broker"
    self        = true
  }

  tags = local.common_tags
}

resource "aws_security_group" "rds" {
  name   = "${var.project_name}-${var.environment}-rds"
  vpc_id = data.aws_vpc.main.id

  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    description     = "Postgres from EKS nodes"
    security_groups = [var.app_security_group_id]
  }

  tags = local.common_tags
}

# ─── Secrets Manager References (no values here — set externally) ───
data "aws_secretsmanager_secret_version" "redis_auth" {
  secret_id = "${var.project_name}/${var.environment}/redis/auth_token"
}

data "aws_secretsmanager_secret_version" "waiting_room_redis_auth" {
  secret_id = "${var.project_name}/${var.environment}/redis/waiting_room_auth_token"
}

data "aws_secretsmanager_secret_version" "db_credentials" {
  secret_id = "${var.project_name}/${var.environment}/rds/credentials"
}

# ─── Locals ───
locals {
  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}
