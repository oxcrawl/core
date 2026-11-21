variable "signing_service" {
  description = "Dedicated regional signer with isolated compute and mTLS terminated by a private ALB."
  type = object({
    asg_arn                = string
    task_security_group_id = string
    execution_role_arn     = string
    task_role_arn          = string
    hostname               = string
    zone_id                = string
    certificate_arn        = string
    trust_store_arn        = string
    replicas               = optional(number, 2)
  })
  default = null
  validation {
    condition = var.signing_service == null ? true : (
      var.signing_service.replicas >= 2 && var.signing_service.replicas <= 16 &&
      floor(var.signing_service.replicas) == var.signing_service.replicas
    )
    error_message = "The signing service requires 2–16 replicas."
  }
}

locals {
  signer_enabled = var.signing_service != null
  signer_url     = local.signer_enabled ? "https://${var.signing_service.hostname}/v1/sign" : var.signer.url
}

resource "aws_ecs_cluster" "signer" {
  count = local.signer_enabled ? 1 : 0
  name  = "${var.name}-signer"
  lifecycle {
    precondition {
      condition = (var.release_verified && var.signing_service.asg_arn != var.dedicated_asg_arn &&
        var.signing_service.task_role_arn != var.task_role_arn &&
        !contains(var.task_security_group_ids, var.signing_service.task_security_group_id) &&
        can(regex("^arn:aws:kms:${var.region}:[0-9]{12}:key/", var.signer.key_id))
      )
      error_message = "Signing requires a verified release, a regional KMS key and isolated compute, task role, and security group."
    }
  }
}

resource "aws_ecs_capacity_provider" "signer" {
  count = local.signer_enabled ? 1 : 0
  name  = "${var.name}-signer-ec2"
  auto_scaling_group_provider {
    auto_scaling_group_arn         = var.signing_service.asg_arn
    managed_draining               = "ENABLED"
    managed_termination_protection = "ENABLED"
    managed_scaling {
      status          = "ENABLED"
      target_capacity = 80
    }
  }
}

resource "aws_ecs_cluster_capacity_providers" "signer" {
  count              = local.signer_enabled ? 1 : 0
  cluster_name       = aws_ecs_cluster.signer[0].name
  capacity_providers = [aws_ecs_capacity_provider.signer[0].name]
}

resource "aws_security_group" "signer_alb" {
  count       = local.signer_enabled ? 1 : 0
  name        = "${var.name}-signer-alb"
  description = "Private signing ingress"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "signer_alb" {
  for_each                     = local.signer_enabled ? toset(var.task_security_group_ids) : toset([])
  security_group_id            = aws_security_group.signer_alb[0].id
  referenced_security_group_id = each.value
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_vpc_security_group_egress_rule" "signer_alb" {
  count                        = local.signer_enabled ? 1 : 0
  security_group_id            = aws_security_group.signer_alb[0].id
  referenced_security_group_id = var.signing_service.task_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 8090
  to_port                      = 8090
}

resource "aws_vpc_security_group_ingress_rule" "signer_task" {
  count                        = local.signer_enabled ? 1 : 0
  security_group_id            = var.signing_service.task_security_group_id
  referenced_security_group_id = aws_security_group.signer_alb[0].id
  ip_protocol                  = "tcp"
  from_port                    = 8090
  to_port                      = 8090
}

resource "aws_lb" "signer" {
  count                      = local.signer_enabled ? 1 : 0
  name                       = "${var.name}-signer"
  internal                   = true
  load_balancer_type         = "application"
  subnets                    = var.private_subnet_ids
  security_groups            = [aws_security_group.signer_alb[0].id]
  drop_invalid_header_fields = true
}

resource "aws_lb_target_group" "signer" {
  count       = local.signer_enabled ? 1 : 0
  name        = "${var.name}-signer"
  port        = 8090
  protocol    = "HTTP"
  target_type = "ip"
  vpc_id      = var.vpc_id
  health_check {
    path    = "/health"
    matcher = "200"
  }
}

resource "aws_lb_listener" "signer" {
  count             = local.signer_enabled ? 1 : 0
  load_balancer_arn = aws_lb.signer[0].arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.signing_service.certificate_arn
  mutual_authentication {
    mode            = "verify"
    trust_store_arn = var.signing_service.trust_store_arn
  }
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.signer[0].arn
  }
}

resource "aws_route53_record" "signer" {
  count   = local.signer_enabled ? 1 : 0
  zone_id = var.signing_service.zone_id
  name    = var.signing_service.hostname
  type    = "A"
  alias {
    name                   = aws_lb.signer[0].dns_name
    zone_id                = aws_lb.signer[0].zone_id
    evaluate_target_health = true
  }
}

resource "aws_ecs_task_definition" "signer" {
  count                    = local.signer_enabled ? 1 : 0
  family                   = "${var.name}-signer"
  network_mode             = "awsvpc"
  requires_compatibilities = ["EC2"]
  cpu                      = "1024"
  memory                   = "2048"
  execution_role_arn       = var.signing_service.execution_role_arn
  task_role_arn            = var.signing_service.task_role_arn
  container_definitions = jsonencode([{
    name            = "signer", image = var.worker_image, essential = true
    user            = "65532:65532", readonlyRootFilesystem = true
    linuxParameters = { initProcessEnabled = true, capabilities = { drop = ["ALL"] } }
    stopTimeout     = 60
    entryPoint      = ["/usr/local/bin/oxcrawl-worker"]
    command         = ["signing-broker", "--bind", "0.0.0.0:8090"]
    ulimits = [
      { name = "nofile", softLimit = 1024, hardLimit = 1024 },
      { name = "memlock", softLimit = 16777216, hardLimit = 16777216 }
    ]
    portMappings = [{ containerPort = 8090, protocol = "tcp" }]
    environment = [for key, value in {
      OXCRAWL_IO_POLICY             = "strict"
      OXCRAWL_CLUSTER_REGION        = var.region
      OXCRAWL_SIGNING_REGION        = var.region
      OXCRAWL_TIKV_PD               = join(",", local.effective_pd)
      OXCRAWL_S3_BUCKET             = var.request_audit_bucket
      OXCRAWL_S3_REGION             = var.region
      OXCRAWL_KMS_KEY_ARN           = var.signer.key_id
      OXCRAWL_KMS_PUBLIC_KEY        = var.signer.public_key
      OXCRAWL_KMS_SIGNER_IDENTITY   = var.signer.identity
      OXCRAWL_KMS_EXPECTED_ROLE_ARN = var.signing_service.task_role_arn
    } : { name = key, value = value }]
    secrets = [{ name = "OXCRAWL_SIGNING_BROKER_TOKEN", valueFrom = var.signer.token_secret_arn }]
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.workers.name
      awslogs-region        = var.region
      awslogs-stream-prefix = "signer"
    } }
  }])
}

resource "aws_ecs_service" "signer" {
  count                              = local.signer_enabled ? 1 : 0
  name                               = "signer"
  cluster                            = aws_ecs_cluster.signer[0].id
  task_definition                    = aws_ecs_task_definition.signer[0].arn
  desired_count                      = var.signing_service.replicas
  availability_zone_rebalancing      = "ENABLED"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  health_check_grace_period_seconds  = 60
  capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.signer[0].name
    weight            = 1
  }
  network_configuration {
    subnets         = var.private_subnet_ids
    security_groups = [var.signing_service.task_security_group_id]
  }
  placement_constraints { type = "distinctInstance" }
  ordered_placement_strategy {
    type  = "spread"
    field = "attribute:ecs.availability-zone"
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.signer[0].arn
    container_name   = "signer"
    container_port   = 8090
  }
  depends_on = [aws_lb_listener.signer, aws_ecs_cluster_capacity_providers.signer]
}
