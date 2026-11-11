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
variable "pd_endpoints" {
  type = list(string)
  validation {
    condition     = length(distinct(var.pd_endpoints)) >= 3
    error_message = "Supply three independently operated regional PD endpoints."
  }
}
variable "s3_bucket" { type = string }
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
variable "regional_rps" {
  type    = number
  default = 0.5
  validation {
    condition     = var.regional_rps > 0 && var.regional_rps <= 0.5
    error_message = "Two active regions must each use at most half the default 1 RPS publisher budget."
  }
}

locals {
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
      condition     = length(distinct([for s in data.aws_subnet.private : s.availability_zone])) >= 2
      error_message = "Private subnets must span at least two AZs."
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
    environment = [
      { name = "OXCRAWL_IO_POLICY", value = "strict" },
      { name = "OXCRAWL_CLUSTER_REGION", value = var.region },
      { name = "OXCRAWL_PARTITIONS", value = "256" },
      { name = "OXCRAWL_ROLE", value = each.value.process },
      { name = "OXCRAWL_WORKER_ROLE", value = each.value.worker },
      { name = "OXCRAWL_TIKV_PD", value = join(",", var.pd_endpoints) },
      { name = "OXCRAWL_S3_BUCKET", value = var.s3_bucket },
      { name = "OXCRAWL_S3_REGION", value = var.region },
      { name = "OXCRAWL_RPS", value = tostring(var.regional_rps) },
      { name = "OXCRAWL_DRAIN_CONCURRENCY", value = tostring(each.value.concurrency) },
      { name = "CRAWL4RS_MAX_IN_FLIGHT", value = tostring(each.value.concurrency) },
      { name = "CRAWL4RS_SQPOLL", value = "0" },
      { name = "OXCRAWL_NAPI", value = "0" },
      { name = "CRAWL4RS_KTLS", value = "0" }
    ]
    secrets = [{ name = "OXCRAWL_INTERNAL_TOKEN", valueFrom = var.internal_token_secret_arn }]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.workers.name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
}
resource "aws_ecs_service" "worker" {
  for_each                           = local.roles
  name                               = each.key
  cluster                            = aws_ecs_cluster.regional.id
  task_definition                    = aws_ecs_task_definition.worker[each.key].arn
  desired_count                      = 2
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
    for_each = each.key == "admit" ? [1] : []
    content {
      target_group_arn = aws_lb_target_group.admit.arn
      container_name   = "worker"
      container_port   = 8081
    }
  }
  depends_on = [aws_ecs_cluster_capacity_providers.regional, aws_lb_listener.admit]
  lifecycle { ignore_changes = [desired_count] }
}
resource "aws_appautoscaling_target" "worker" {
  for_each           = local.roles
  min_capacity       = 2
  max_capacity       = each.key == "admit" ? 16 : 128
  resource_id        = "service/${aws_ecs_cluster.regional.name}/${aws_ecs_service.worker[each.key].name}"
  scalable_dimension = "ecs:service:DesiredCount"
  service_namespace  = "ecs"
}
resource "aws_appautoscaling_policy" "worker" {
  for_each           = local.roles
  name               = "${var.name}-${each.key}"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.worker[each.key].resource_id
  scalable_dimension = aws_appautoscaling_target.worker[each.key].scalable_dimension
  service_namespace  = "ecs"
  target_tracking_scaling_policy_configuration {
    target_value       = each.key == "admit" ? 60 : 30
    scale_in_cooldown  = 300
    scale_out_cooldown = 30
    dynamic "predefined_metric_specification" {
      for_each = each.key == "admit" ? [1] : []
      content { predefined_metric_type = "ECSServiceAverageCPUUtilization" }
    }
    dynamic "customized_metric_specification" {
      for_each = each.key == "admit" ? [] : [1]
      content {
        namespace   = "OxCrawl"
        metric_name = "BacklogDrainSeconds"
        statistic   = "Average"
        dimensions {
          name  = "Cluster"
          value = aws_ecs_cluster.regional.name
        }
        dimensions {
          name  = "Lane"
          value = each.key
        }
      }
    }
  }
}
output "admit_endpoint" { value = "http://${aws_lb.admit.dns_name}:8081" }
output "cluster_name" { value = aws_ecs_cluster.regional.name }
