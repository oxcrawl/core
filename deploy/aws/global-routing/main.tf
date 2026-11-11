# Route new requests to healthy REGIONAL GATEWAYS, never directly to core.
# Gateways must preserve regional crawl identifiers for existing tasks.
terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
}
variable "zone_id" { type = string }
variable "hostname" { type = string }
variable "routing_verified" {
  type    = bool
  default = false
}
variable "gateways" {
  type = map(object({ dns_name = string, zone_id = string }))
  validation {
    condition     = toset(keys(var.gateways)) == toset(["ap-northeast-1", "ap-southeast-1"])
    error_message = "Provide independent Tokyo and Singapore gateway ALB aliases."
  }
}
resource "aws_route53_record" "regional" {
  for_each       = var.gateways
  zone_id        = var.zone_id
  name           = var.hostname
  type           = "A"
  set_identifier = each.key
  latency_routing_policy { region = each.key }
  alias {
    name                   = each.value.dns_name
    zone_id                = each.value.zone_id
    evaluate_target_health = true
  }
  lifecycle {
    precondition {
      condition     = var.routing_verified
      error_message = "Verify owner-region routing for existing tasks and unhealthy-region admission before enabling global DNS."
    }
  }
}
