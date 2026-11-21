variable "admit_tls" {
  description = "Private Admit HTTPS name. Peer Gateways reach it over private cross-region networking."
  type = object({
    hostname        = string
    zone_id         = string
    certificate_arn = string
    peer_cidrs      = optional(set(string), [])
  })
  default = null
  validation {
    condition = var.admit_tls == null ? true : alltrue([
      for cidr in var.admit_tls.peer_cidrs : can(cidrhost(cidr, 0)) && !endswith(cidr, "/0")
    ])
    error_message = "Peer Admit listeners require scoped private CIDRs."
  }
}

variable "application" {
  description = "Regional Gateway and Web services. Both regions must use the same shared PostgreSQL writer and quota policy."
  type = object({
    public_subnet_ids        = set(string)
    certificate_arn          = string
    gateway_image            = string
    web_image                = string
    execution_role_arn       = string
    gateway_task_role_arn    = string
    web_task_role_arn        = string
    database_writer_hostname = string
    database_url_secret_arn  = string
    database_ca_secret_arn   = string
    environment              = optional(map(string), {})
    secrets                  = optional(map(string), {})
    gateway_replicas         = optional(number, 2)
    web_replicas             = optional(number, 2)
    peer                     = optional(object({ url = string, token_secret_arn = string }))
    web_acl_arn              = optional(string)
  })
  default = null
  validation {
    condition = var.application == null ? true : alltrue([
      for value in [var.application.gateway_image, var.application.web_image] :
      can(regex("@sha256:[0-9a-f]{64}$", value))
      ]) && alltrue([
      for count in [var.application.gateway_replicas, var.application.web_replicas] :
      count >= 2 && count <= 32 && floor(count) == count
    ]) && (var.application.peer == null ? true : can(regex("^https://[^/?#@]+$", var.application.peer.url)))
    error_message = "Pin both images by digest, run 2–32 replicas per service, and use a private HTTPS origin for the peer."
  }
  validation {
    condition = var.application == null ? true : !contains(
      concat(keys(var.application.environment), keys(var.application.secrets)),
      "OXCRAWL_GATEWAY_SOURCE_POLICY_FINGERPRINT"
    )
    error_message = "Set the Gateway source policy fingerprint through approved_source_manifest.fingerprint."
  }
}

locals {
  app_roles = var.application == null ? {} : {
    gateway = { image = var.application.gateway_image, port = 8080, cpu = 1024, memory = 2048, replicas = var.application.gateway_replicas, path = "/ready", role = var.application.gateway_task_role_arn }
    web     = { image = var.application.web_image, port = 80, cpu = 256, memory = 512, replicas = var.application.web_replicas, path = "/health", role = var.application.web_task_role_arn }
  }
  gateway_environment = var.application == null ? {} : merge(var.application.environment, {
    OXCRAWL_DATABASE_WRITER  = var.application.database_writer_hostname
    OXCRAWL_GATEWAY_REGION   = var.region
    OXCRAWL_WORKER_URL       = try("https://${var.admit_tls.hostname}", "")
    OXCRAWL_DURABLE_AGENTS   = "1"
    OXCRAWL_DURABLE_MONITORS = "1"
    OXCRAWL_TRUST_ALB        = "1"
    OXCRAWL_PUBLIC           = "1"
    }, var.application.peer == null ? {} : { OXCRAWL_PEER_WORKER_URL = var.application.peer.url },
    local.approved_source_fingerprint == null ? {} : {
      OXCRAWL_GATEWAY_SOURCE_POLICY_FINGERPRINT = local.approved_source_fingerprint
      OXCRAWL_COMPACT_BILLING_SUBMISSIONS       = "1"
  })
  gateway_secrets = var.application == null ? {} : merge(var.application.secrets, {
    OXCRAWL_INTERNAL_TOKEN  = var.internal_token_secret_arn
    OXCRAWL_DATABASE_URL    = var.application.database_url_secret_arn
    OXCRAWL_DATABASE_CA_PEM = var.application.database_ca_secret_arn
  }, var.application.peer == null ? {} : { OXCRAWL_PEER_WORKER_TOKEN = var.application.peer.token_secret_arn })
  evidence_routes = var.application == null ? {} : {
    directory = { priority = 20, path = "/.well-known/http-message-signatures-directory", regex = "^/[.]well-known/http-message-signatures-directory(.*)$", replace = "/public/signing/directory$1" }
    origins   = { priority = 21, path = "/.well-known/oxcrawl-crawl-origins.json", regex = "^/[.]well-known/oxcrawl-crawl-origins[.]json(.*)$", replace = "/public/signing/origins$1" }
    records   = { priority = 22, path = "/.well-known/oxcrawl-crawl-records.json", regex = "^/[.]well-known/oxcrawl-crawl-records[.]json(.*)$", replace = "/public/signing/records$1" }
    proof     = { priority = 23, path = "/crawler-auth/proof/*", regex = "^/crawler-auth/proof/(.*)$", replace = "/public/signing/proof/$1" }
  }
}

resource "aws_lb_listener" "admit_tls" {
  count             = var.admit_tls == null ? 0 : 1
  load_balancer_arn = aws_lb.admit.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.admit_tls.certificate_arn
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.admit.arn
  }
}

resource "aws_route53_record" "admit_tls" {
  count   = var.admit_tls == null ? 0 : 1
  zone_id = var.admit_tls.zone_id
  name    = var.admit_tls.hostname
  type    = "A"
  alias {
    name                   = aws_lb.admit.dns_name
    zone_id                = aws_lb.admit.zone_id
    evaluate_target_health = true
  }
}

resource "aws_vpc_security_group_ingress_rule" "admit_peer" {
  for_each          = var.admit_tls == null ? toset([]) : var.admit_tls.peer_cidrs
  security_group_id = var.alb_security_group_ids[0]
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

data "aws_subnet" "public" {
  for_each = var.application == null ? toset([]) : var.application.public_subnet_ids
  id       = each.value
}

resource "aws_security_group" "edge" {
  count       = var.application == null ? 0 : 1
  name        = "${var.name}-edge"
  description = "Public regional HTTPS ingress"
  vpc_id      = var.vpc_id
}

resource "aws_security_group" "application" {
  for_each    = local.app_roles
  name        = "${var.name}-${each.key}-tasks"
  description = "Only the regional ALB can reach the service port"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "edge_https" {
  count             = var.application == null ? 0 : 1
  security_group_id = aws_security_group.edge[0].id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_ingress_rule" "application" {
  for_each                     = local.app_roles
  security_group_id            = aws_security_group.application[each.key].id
  referenced_security_group_id = aws_security_group.edge[0].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.port
  to_port                      = each.value.port
}

resource "aws_vpc_security_group_egress_rule" "edge_application" {
  for_each                     = local.app_roles
  security_group_id            = aws_security_group.edge[0].id
  referenced_security_group_id = aws_security_group.application[each.key].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.port
  to_port                      = each.value.port
}

resource "aws_vpc_security_group_egress_rule" "gateway" {
  count             = var.application == null ? 0 : 1
  security_group_id = aws_security_group.application["gateway"].id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 1
  to_port           = 65535
}

resource "aws_vpc_security_group_ingress_rule" "admit_gateway" {
  count                        = var.application == null ? 0 : 1
  security_group_id            = var.alb_security_group_ids[0]
  referenced_security_group_id = aws_security_group.application["gateway"].id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_vpc_security_group_ingress_rule" "database_gateway" {
  count                        = var.application == null || var.gateway_database == null ? 0 : 1
  security_group_id            = aws_security_group.gateway_database[0].id
  referenced_security_group_id = aws_security_group.application["gateway"].id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_lb" "edge" {
  count                      = var.application == null ? 0 : 1
  name                       = "${var.name}-edge"
  load_balancer_type         = "application"
  subnets                    = var.application.public_subnet_ids
  security_groups            = [aws_security_group.edge[0].id]
  drop_invalid_header_fields = true
  preserve_host_header       = true
  idle_timeout               = 180
  xff_header_processing_mode = "append"
  lifecycle {
    precondition {
      condition     = var.admit_tls != null && length(distinct([for subnet in data.aws_subnet.public : subnet.availability_zone])) >= 2 && alltrue([for subnet in data.aws_subnet.public : subnet.vpc_id == var.vpc_id])
      error_message = "The application requires private Admit TLS and two public AZ subnets in its VPC."
    }
    precondition {
      condition = (can(regex("^[a-z0-9.-]+[.]rds[.]amazonaws[.]com$", var.application.database_writer_hostname)) &&
      (var.gateway_database == null ? true : var.application.database_writer_hostname == aws_db_instance.gateway[0].address))
      error_message = "Use the actual shared RDS writer hostname. Create the writer before rolling out the Gateways."
    }
    precondition {
      condition = length(setintersection(toset(keys(local.gateway_environment)), toset(keys(local.gateway_secrets)))) == 0 && alltrue([
        for arn in values(local.gateway_secrets) :
        can(regex("^arn:aws:(secretsmanager|ssm):${var.region}:[0-9]{12}:(secret:|parameter/).+", arn))
      ])
      error_message = "Inject Gateway secrets from its own region and do not override configuration with duplicate names."
    }
  }
}

resource "aws_wafv2_web_acl_association" "edge" {
  count        = try(var.application.web_acl_arn, null) == null ? 0 : 1
  resource_arn = aws_lb.edge[0].arn
  web_acl_arn  = var.application.web_acl_arn
}

resource "aws_lb_target_group" "application" {
  for_each             = local.app_roles
  name                 = "${var.name}-${each.key}"
  target_type          = "ip"
  protocol             = "HTTP"
  port                 = each.value.port
  vpc_id               = var.vpc_id
  deregistration_delay = 60
  health_check {
    path    = each.value.path
    matcher = "200"
  }
}

resource "aws_lb_listener" "edge" {
  count             = var.application == null ? 0 : 1
  load_balancer_arn = aws_lb.edge[0].arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.application.certificate_arn
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.application["web"].arn
  }
}

resource "aws_lb_listener_rule" "gateway_api" {
  count        = var.application == null ? 0 : 1
  listener_arn = aws_lb_listener.edge[0].arn
  priority     = 10
  condition {
    path_pattern { values = ["/api/*"] }
  }
  transform {
    type = "url-rewrite"
    url_rewrite_config {
      rewrite {
        regex   = "^/api/(.*)$"
        replace = "/$1"
      }
    }
  }
  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.application["gateway"].arn
  }
}

resource "aws_lb_listener_rule" "gateway_direct" {
  count        = var.application == null ? 0 : 1
  listener_arn = aws_lb_listener.edge[0].arn
  priority     = 11
  condition {
    path_pattern { values = ["/v1/*"] }
  }
  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.application["gateway"].arn
  }
}

resource "aws_lb_target_group" "evidence" {
  count       = var.application == null ? 0 : 1
  name        = "${var.name}-evidence"
  target_type = "ip"
  protocol    = "HTTP"
  port        = 8081
  vpc_id      = var.vpc_id
  health_check {
    path    = "/ready"
    matcher = "200"
  }
}

resource "aws_vpc_security_group_ingress_rule" "evidence" {
  count                        = var.application == null ? 0 : 1
  security_group_id            = var.task_security_group_ids[0]
  referenced_security_group_id = aws_security_group.edge[0].id
  ip_protocol                  = "tcp"
  from_port                    = 8081
  to_port                      = 8081
}

resource "aws_vpc_security_group_egress_rule" "evidence" {
  count                        = var.application == null ? 0 : 1
  security_group_id            = aws_security_group.edge[0].id
  referenced_security_group_id = var.task_security_group_ids[0]
  ip_protocol                  = "tcp"
  from_port                    = 8081
  to_port                      = 8081
}

resource "aws_lb_listener_rule" "evidence" {
  for_each     = local.evidence_routes
  listener_arn = aws_lb_listener.edge[0].arn
  priority     = each.value.priority
  condition {
    path_pattern { values = [each.value.path] }
  }
  condition {
    http_request_method { values = ["GET", "HEAD"] }
  }
  transform {
    type = "url-rewrite"
    url_rewrite_config {
      rewrite {
        regex   = each.value.regex
        replace = each.value.replace
      }
    }
  }
  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.evidence[0].arn
  }
}

resource "aws_ecs_task_definition" "application" {
  for_each                 = local.app_roles
  family                   = "${var.name}-${each.key}"
  network_mode             = "awsvpc"
  requires_compatibilities = ["EC2"]
  cpu                      = tostring(each.value.cpu)
  memory                   = tostring(each.value.memory)
  execution_role_arn       = var.application.execution_role_arn
  task_role_arn            = each.value.role
  container_definitions = jsonencode([{
    name         = each.key
    image        = each.value.image
    essential    = true
    stopTimeout  = 120
    portMappings = [{ containerPort = each.value.port, protocol = "tcp" }]
    environment  = each.key == "gateway" ? [for key, value in local.gateway_environment : { name = key, value = value }] : []
    secrets      = each.key == "gateway" ? [for key, value in local.gateway_secrets : { name = key, valueFrom = value }] : []
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.workers.name
      awslogs-region        = var.region
      awslogs-stream-prefix = each.key
    } }
  }])
  lifecycle {
    precondition {
      condition = each.key != "gateway" || local.approved_source_fingerprint == null || (
        lookup(var.application.environment, "OXCRAWL_COMPACT_BILLING_SUBMISSIONS", "1") == "1" &&
        !contains(keys(var.application.secrets), "OXCRAWL_COMPACT_BILLING_SUBMISSIONS")
      )
      error_message = "An approved-source Gateway requires billing submission cleanup as a plain enabled setting."
    }
  }
}

resource "aws_ecs_service" "application" {
  for_each                           = local.app_roles
  name                               = each.key
  cluster                            = aws_ecs_cluster.regional.id
  task_definition                    = aws_ecs_task_definition.application[each.key].arn
  desired_count                      = each.value.replicas
  availability_zone_rebalancing      = "ENABLED"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  health_check_grace_period_seconds  = 60
  capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.regional.name
    weight            = 1
  }
  network_configuration {
    subnets         = var.private_subnet_ids
    security_groups = [aws_security_group.application[each.key].id]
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
    target_group_arn = aws_lb_target_group.application[each.key].arn
    container_name   = each.key
    container_port   = each.value.port
  }
  depends_on = [aws_ecs_cluster_capacity_providers.regional, aws_lb_listener_rule.gateway_api, aws_route53_record.admit_tls]
}

output "application_alias" {
  value = var.application == null ? null : { dns_name = aws_lb.edge[0].dns_name, zone_id = aws_lb.edge[0].zone_id }
}
