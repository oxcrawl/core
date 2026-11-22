# New regional stack only. Never run against the historical parent directory.
terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  type = string
  validation {
    condition     = contains(["ap-northeast-1", "ap-southeast-1"], var.region)
    error_message = "Use a separately operated Tokyo or Singapore regional stack."
  }
}
variable "name" { type = string }
variable "vpc_id" { type = string }
variable "private_subnet_ids" {
  type = list(string)
  validation {
    condition     = length(var.private_subnet_ids) >= 2
    error_message = "At least two private subnets across AZs are required."
  }
}
variable "task_security_group_ids" { type = list(string) }
variable "alb_security_group_ids" { type = list(string) }
variable "dedicated_asg_arn" { type = string }
variable "execution_role_arn" { type = string }
variable "task_role_arn" { type = string }
variable "internal_token_secret_arn" { type = string }
variable "audit_read_token_secret_arn" {
  description = "Optional operator-only secret ARN for audit searches on admission replicas."
  type        = string
  default     = null
}
variable "pd_endpoints" {
  type    = list(string)
  default = []
  validation {
    condition     = length(var.pd_endpoints) == 0 || length(distinct(var.pd_endpoints)) >= 3
    error_message = "Supply three independently operated regional PD endpoints."
  }
}
variable "s3_bucket" { type = string }
variable "request_audit_bucket" { type = string }
variable "approved_source_manifest" {
  description = "Regional approved-source manifest version and its reviewed runtime fingerprint."
  type = object({
    secret_arn  = string
    version_id  = string
    fingerprint = optional(string)
  })
  default = null
  validation {
    condition = var.approved_source_manifest == null ? true : (
      can(regex("^arn:aws:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]+-[A-Za-z0-9]{6}$", var.approved_source_manifest.secret_arn)) &&
      can(regex("^[^:\\s]{32,64}$", var.approved_source_manifest.version_id))
    )
    error_message = "Supply a complete Secrets Manager secret ARN and its 32–64 character version ID."
  }
  validation {
    condition = var.approved_source_manifest == null ? true : can(
      regex("^[0-9a-f]{64}$", var.approved_source_manifest.fingerprint)
    )
    error_message = "Supply the reviewed approved-source fingerprint as a lowercase SHA-256 hex digest."
  }
}
variable "signer" {
  description = "Regional HTTPS signing broker and ECS secret references for the fetch lanes."
  type = object({
    url                    = string
    identity               = string
    key_id                 = string
    public_key             = string
    ca_der                 = string
    token_secret_arn       = string
    client_cert_secret_arn = string
    client_key_secret_arn  = string
  })
  validation {
    condition = (
      can(regex("^https://[^/?#@]+/v1/sign$", var.signer.url)) &&
      can(regex("^https://[^/?#@]+/$", var.signer.identity)) &&
      alltrue([for value in values(var.signer) : trimspace(value) != ""])
    )
    error_message = "Supply the HTTPS signing endpoint, HTTPS identity, trust material and all signer secret references."
  }
}
variable "worker_image" {
  type = string
  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.worker_image))
    error_message = "Pin the worker image by digest."
  }
}
variable "browser_image" {
  type = string
  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.browser_image))
    error_message = "Pin the browser worker image by digest."
  }
}
variable "release_verified" {
  type    = bool
  default = false
}
variable "replicas" {
  description = "Independent per-region desired counts for admission and each fetch lane."
  type = object({
    admit   = number
    http    = number
    browser = number
  })
  default = { admit = 2, http = 2, browser = 2 }
  validation {
    condition = alltrue([
      for count in values(var.replicas) : count >= 2 && count <= 128 && count == floor(count)
    ])
    error_message = "Each service requires an integer replica count from 2 through 128."
  }
}
variable "deployment_scope" {
  description = "Tokyo-only cutover preserves the existing regional allocation. Dual-region stacks divide the budget."
  type        = string
  default     = "dual-region"
  validation {
    condition     = contains(["tokyo-only", "dual-region"], var.deployment_scope)
    error_message = "Choose tokyo-only or dual-region."
  }
}
variable "regional_rps" {
  type    = number
  default = 0.5
  validation {
    condition     = var.regional_rps >= 0.1 && var.regional_rps <= 1 && floor(var.regional_rps * 1000) == var.regional_rps * 1000
    error_message = "Allocate 0.1 to 1 request per second in whole milli-RPS increments."
  }
}

locals {
  approved_source_fingerprint = try(var.approved_source_manifest.fingerprint, null)
  roles = {
    admit   = { process = "admit", worker = "http", cpu = 1024, memory = 2048, concurrency = 32 }
    http    = { process = "fetch", worker = "http", cpu = 2048, memory = 4096, concurrency = 128 }
    browser = { process = "fetch", worker = "browser", cpu = 4096, memory = 8192, concurrency = 8 }
  }
}

data "aws_subnet" "private" {
  for_each = toset(var.private_subnet_ids)
  id       = each.value
}

resource "aws_ecs_cluster" "regional" {
  name = var.name
  setting {
    name  = "containerInsights"
    value = "enhanced"
  }
  lifecycle {
    precondition {
      condition = var.deployment_scope == "tokyo-only" ? (
        var.region == "ap-northeast-1" && try(var.application.peer, null) == null &&
        (var.admit_tls == null ? true : length(var.admit_tls.peer_cidrs) == 0) &&
        (var.gateway_database == null ? true : length(var.gateway_database.peer_client_cidrs) == 0)
      ) : var.regional_rps <= 0.5
      error_message = "Tokyo-only requires ap-northeast-1 with no peer. Dual-region deployments may allocate at most 500 milli-RPS per region."
    }
    precondition {
      condition     = length(distinct([for s in data.aws_subnet.private : s.availability_zone])) >= 2
      error_message = "Private subnets must span at least two AZs."
    }
    precondition {
      condition     = var.quorum != null ? length(var.pd_endpoints) == 0 : length(distinct(var.pd_endpoints)) >= 3
      error_message = "Choose the managed three-AZ quorum or supply three external PD endpoints."
    }
    precondition {
      condition     = var.release_verified
      error_message = "Release blocked until strict I/O, container probes, state migration and regional routing have been verified."
    }
  }
}
resource "aws_ecs_capacity_provider" "regional" {
  name = "${var.name}-ec2"
  auto_scaling_group_provider {
    auto_scaling_group_arn         = var.dedicated_asg_arn
    managed_draining               = "ENABLED"
    managed_termination_protection = "ENABLED"
    managed_scaling {
      status                    = "ENABLED"
      target_capacity           = 80
      minimum_scaling_step_size = 1
      maximum_scaling_step_size = 10
    }
  }
}
resource "aws_ecs_cluster_capacity_providers" "regional" {
  cluster_name       = aws_ecs_cluster.regional.name
  capacity_providers = [aws_ecs_capacity_provider.regional.name]
  default_capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.regional.name
    weight            = 1
    base              = 0
  }
}
resource "aws_cloudwatch_log_group" "workers" {
  name              = "/ecs/${var.name}"
  retention_in_days = 30
}
resource "aws_lb" "admit" {
  name               = "${var.name}-admit"
  internal           = true
  load_balancer_type = "application"
  subnets            = var.private_subnet_ids
  security_groups    = var.alb_security_group_ids
}
resource "aws_lb_target_group" "admit" {
  name                 = "${var.name}-admit"
  port                 = 8081
  protocol             = "HTTP"
  target_type          = "ip"
  vpc_id               = var.vpc_id
  deregistration_delay = 30
  health_check {
    path                = "/ready"
    matcher             = "200"
    interval            = 15
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}
resource "aws_lb_listener" "admit" {
  load_balancer_arn = aws_lb.admit.arn
  port              = 8081
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.admit.arn
  }
}
resource "aws_ecs_task_definition" "worker" {
  for_each                 = local.roles
  family                   = "${var.name}-${each.key}"
  network_mode             = "awsvpc"
  requires_compatibilities = ["EC2"]
  cpu                      = tostring(each.value.cpu)
  memory                   = tostring(each.value.memory)
  execution_role_arn       = var.execution_role_arn
  task_role_arn            = var.task_role_arn
  container_definitions = jsonencode([{
    name        = "worker"
    image       = each.key == "browser" ? var.browser_image : var.worker_image
    essential   = true
    cpu         = each.value.cpu
    memory      = each.value.memory
    stopTimeout = 60
    entryPoint  = ["/usr/local/bin/oxcrawl-worker"]
    command     = ["serve", "--bind", "0.0.0.0:8081"]
    healthCheck = {
      command     = ["CMD", "/usr/local/bin/oxcrawl-worker", "health"]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = each.key == "browser" ? 120 : 60
    }
    portMappings = [{ containerPort = 8081, protocol = "tcp" }]
    ulimits = [
      { name = "nofile", softLimit = 65536, hardLimit = 65536 },
      { name = "memlock", softLimit = 8388608, hardLimit = 8388608 }
    ]
    environment = concat([
      { name = "OXCRAWL_IO_POLICY", value = "strict" },
      { name = "OXCRAWL_CLUSTER_REGION", value = var.region },
      { name = "OXCRAWL_PARTITIONS", value = "256" },
      { name = "OXCRAWL_ROLE", value = each.value.process },
      { name = "OXCRAWL_WORKER_ROLE", value = each.value.worker },
      { name = "OXCRAWL_TIKV_PD", value = join(",", local.effective_pd) },
      { name = "OXCRAWL_S3_BUCKET", value = var.s3_bucket },
      { name = "OXCRAWL_S3_REGION", value = var.region },
      { name = "OXCRAWL_REQUEST_AUDIT_BUCKET", value = var.request_audit_bucket },
      { name = "OXCRAWL_RPS", value = tostring(var.regional_rps) },
      { name = "OXCRAWL_DRAIN_CONCURRENCY", value = tostring(each.value.concurrency) },
      { name = "CRAWL4RS_MAX_IN_FLIGHT", value = tostring(each.value.concurrency) },
      { name = "CRAWL4RS_SQPOLL", value = "0" },
      { name = "OXCRAWL_NAPI", value = "0" },
      { name = "CRAWL4RS_KTLS", value = "0" }
      ], each.key == "admit" ? [] : [
      { name = "OXCRAWL_ORIGIN_BURST", value = "2" },
      { name = "OXCRAWL_ORIGIN_RPS_MILLI", value = tostring(var.regional_rps * 1000) },
      { name = "OXCRAWL_SIGNER_URL", value = local.signer_url },
      { name = "OXCRAWL_SIGNER_IDENTITY", value = var.signer.identity },
      { name = "OXCRAWL_SIGNER_KEY_ID", value = var.signer.key_id },
      { name = "OXCRAWL_SIGNER_PUBLIC_KEY", value = var.signer.public_key },
      { name = "OXCRAWL_SIGNER_CA_DER", value = var.signer.ca_der },
      { name = "OXCRAWL_SIGNER_MTLS_REQUIRED", value = "1" }
      ], var.approved_source_manifest == null ? [] : [
      { name = "OXCRAWL_APPROVED_SOURCES_REQUIRED", value = "1" }
      ], local.approved_source_fingerprint == null ? [] : [
      { name = "OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT", value = local.approved_source_fingerprint }
    ])
    secrets = concat([{ name = "OXCRAWL_INTERNAL_TOKEN", valueFrom = var.internal_token_secret_arn }], each.key == "admit" ? [] : [
      { name = "OXCRAWL_SIGNER_TOKEN", valueFrom = var.signer.token_secret_arn },
      { name = "OXCRAWL_SIGNER_CLIENT_CERT_DER", valueFrom = var.signer.client_cert_secret_arn },
      { name = "OXCRAWL_SIGNER_CLIENT_KEY_DER", valueFrom = var.signer.client_key_secret_arn }
      ], var.approved_source_manifest == null ? [] : [
      {
        name      = "OXCRAWL_APPROVED_SOURCES"
        valueFrom = "${var.approved_source_manifest.secret_arn}:::${var.approved_source_manifest.version_id}"
      }
      ], each.key == "admit" && var.audit_read_token_secret_arn != null ? [
      { name = "OXCRAWL_AUDIT_READ_TOKEN", valueFrom = var.audit_read_token_secret_arn }
    ] : [])
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.workers.name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
  lifecycle {
    precondition {
      condition = each.key != "admit" || var.audit_read_token_secret_arn == null ? true : (
        var.audit_read_token_secret_arn != var.internal_token_secret_arn &&
        can(regex("^arn:aws:secretsmanager:${var.region}:[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]+-[A-Za-z0-9]{6}$", var.audit_read_token_secret_arn))
      )
      error_message = "Audit search requires a distinct regional Secrets Manager secret."
    }
    precondition {
      condition = var.approved_source_manifest == null ? true : startswith(
        var.approved_source_manifest.secret_arn, "arn:aws:secretsmanager:${var.region}:"
      )
      error_message = "Inject approved-source manifests from the worker's own AWS region."
    }
    precondition {
      condition = each.key == "admit" || alltrue([
        for arn in [var.signer.token_secret_arn, var.signer.client_cert_secret_arn, var.signer.client_key_secret_arn] :
        can(regex("^arn:aws:(secretsmanager|ssm):${var.region}:[0-9]{12}:(secret:|parameter/).+", arn))
      ])
      error_message = "Inject signer credentials from the worker's own AWS region."
    }
  }
}
resource "aws_ecs_service" "worker" {
  for_each                           = local.roles
  name                               = each.key
  cluster                            = aws_ecs_cluster.regional.id
  task_definition                    = aws_ecs_task_definition.worker[each.key].arn
  desired_count                      = var.replicas[each.key]
  availability_zone_rebalancing      = "ENABLED"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  health_check_grace_period_seconds  = each.key == "admit" ? 60 : null
  enable_execute_command             = false
  capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.regional.name
    weight            = 1
  }
  network_configuration {
    subnets         = var.private_subnet_ids
    security_groups = var.task_security_group_ids
  }
  ordered_placement_strategy {
    type  = "spread"
    field = "attribute:ecs.availability-zone"
  }
  ordered_placement_strategy {
    type  = "spread"
    field = "instanceId"
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  dynamic "load_balancer" {
    for_each = each.key == "admit" ? [aws_lb_target_group.admit.arn] : each.key == "http" && var.application != null ? [aws_lb_target_group.evidence[0].arn] : []
    content {
      target_group_arn = load_balancer.value
      container_name   = "worker"
      container_port   = 8081
    }
  }
  depends_on = [aws_ecs_cluster_capacity_providers.regional, aws_lb_listener.admit, aws_lb_listener_rule.evidence, aws_route53_record.signer, aws_instance.data]
}
output "admit_endpoint" { value = var.admit_tls == null ? "http://${aws_lb.admit.dns_name}:8081" : "https://${var.admit_tls.hostname}" }
output "cluster_name" { value = aws_ecs_cluster.regional.name }
